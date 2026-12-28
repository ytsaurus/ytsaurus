#include "yql_ytflow_session_aggregate.h"
#include "yql_ytflow_constants.h"
#include "yql_ytflow_join_utils.h"
#include "yql_ytflow_utils.h"

#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_hopping.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>

#include <util/string/cast.h>


namespace NYql {

using namespace NNodes;

namespace {

const TExprNode& UnwrapCoalesceTrue(const TExprNode& node)
{
    if (!node.IsCallable("Coalesce") || node.ChildrenSize() != 2) {
        return node;
    }

    const auto& fallback = node.Tail();
    if (!fallback.IsCallable("Bool") || fallback.ChildrenSize() != 1) {
        return node;
    }

    if (!fallback.Head().IsAtom("true")) {
        return node;
    }

    return node.Head();
}

bool MatchesBinaryOperation(
    const TExprNode& node,
    TStringBuf callable,
    const TExprNode* leftOperand,
    const TExprNode* rightOperand)
{
    if (!node.IsCallable(callable) || node.ChildrenSize() != 2) {
        return false;
    }

    const auto* actualLeftOperand = node.Child(0);
    const auto* actualRightOperand = node.Child(1);
    return CompareExprTrees(actualLeftOperand, leftOperand) &&
        CompareExprTrees(actualRightOperand, rightOperand);
}

// TODO(artemmashin): Remove this logic after migrating to EventSessionWindow.
const TExprNode* FindSessionTimeout(const TCoSessionWindowTraits& traits)
{
    // The SQL translator's two-argument form becomes (startsNewSession, currentTime) after type annotation.
    const auto update = traits.UpdateState();
    const auto& body = update.Body().Ref();
    if (update.Args().Size() != 2 || !body.IsList() || body.ChildrenSize() != 2) {
        return nullptr;
    }

    const auto* previous = update.Args().Arg(1).Raw();
    const auto* current = body.Child(1);
    const auto& predicate = body.Head();
    if (!predicate.IsCallable("And") || predicate.ChildrenSize() != 2) {
        return nullptr;
    }

    const TExprNode* resultTimeout = nullptr;
    for (size_t index = 0; index < 2; ++index) {
        const auto& distinct = *predicate.Child(index);
        if (!MatchesBinaryOperation(distinct, "AggrNotEquals", current, previous) &&
            !MatchesBinaryOperation(distinct, "AggrNotEquals", previous, current))
        {
            continue;
        }

        const auto& compare = UnwrapCoalesceTrue(*predicate.Child(1 - index));
        if (!compare.IsCallable("<") || compare.ChildrenSize() != 2) {
            continue;
        }

        const auto& delta = compare.Tail();
        if (!delta.IsCallable("If") || delta.ChildrenSize() != 3) {
            continue;
        }

        if (!MatchesBinaryOperation(UnwrapCoalesceTrue(delta.Head()), "<", previous, current)) {
            continue;
        }

        if (!MatchesBinaryOperation(*delta.Child(1), "-", current, previous) ||
            !MatchesBinaryOperation(*delta.Child(2), "-", previous, current))
        {
            continue;
        }

        resultTimeout = compare.Child(0);
        break;
    }

    return resultTimeout;
}

TExprNode::TPtr BuildRoundUpTimestampLambda(
    TPositionHandle pos,
    TExprContext& ctx,
    TTypeAnnotationContext& types)
{
    // Round up to a whole second while keeping the timestamp in microseconds.
    return BuildLambdaFromSExprFactory(
        R"((
        (let factory (lambda '() (lambda '(timestamp) (block '(
            (let remainder (Unwrap (Mod
                (BitCast timestamp 'Uint64)
                (Uint64 '1000000))))
            (return (If
                (Equal remainder (Uint64 '0))
                timestamp
                (Unwrap (Add
                    timestamp
                    (SafeCast
                        (Sub (Uint64 '1000000) remainder)
                        (DataType 'Interval)))))))))))
        (return factory)
        ))",
        {},
        pos,
        ctx,
        types);
}

} // namespace

TMaybe<TSessionTraits> ExtractSessionTraits(const TCoAggregate& aggregate, TExprContext& ctx)
{
    auto sessionSetting = GetSetting(aggregate.Settings().Ref(), "session");
    YQL_ENSURE(sessionSetting);

    auto fail = [&] (TStringBuf message) -> TMaybe<TSessionTraits> {
        ctx.AddError(TIssue(
            ctx.GetPosition(aggregate.Pos()),
            TString(message)));

        return Nothing();
    };

    const auto* sessionSettingValue = sessionSetting->Child(1);
    const auto traits = sessionSettingValue->ChildPtr(1);
    if (!traits->IsCallable("SessionWindowTraits") || traits->ChildrenSize() != 5) {
        return fail("Ytflow supports only two-argument temporal SessionWindow");
    }

    const TCoSessionWindowTraits sessionTraits(traits);
    const auto initStateType = sessionTraits.InitState().Ref().GetTypeAnn();
    YQL_ENSURE(initStateType, "SessionWindow InitState must have a type annotation before physical optimization");

    const auto* timeType = RemoveOptionalType(initStateType);
    if (timeType->GetKind() != ETypeAnnotationKind::Data ||
        timeType->Cast<TDataExprType>()->GetSlot() != EDataSlot::Timestamp)
    {
        return fail("Ytflow SessionWindow time must be Timestamp or Timestamp?");
    }

    const auto* timeout = FindSessionTimeout(sessionTraits);
    if (!timeout) {
        return fail("Ytflow supports only two-argument temporal SessionWindow");
    }

    constexpr TStringBuf invalidTimeoutMessage = "SessionWindow timeout must be a constant non-negative Interval";
    if (!timeout->IsCallable("Interval") || timeout->ChildrenSize() != 1) {
        return fail(invalidTimeoutMessage);
    }

    const auto& intervalValue = timeout->Head();
    if (!intervalValue.IsAtom()) {
        return fail(invalidTimeoutMessage);
    }

    i64 microseconds = 0;
    if (!TryFromString(intervalValue.Content(), microseconds) || microseconds < 0) {
        return fail(invalidTimeoutMessage);
    }

    TExprNode::TPtr key, sort, init, update;
    const TTypeAnnotationNode* keyType = nullptr;
    const TTypeAnnotationNode* paramsType = nullptr;
    ExtractSessionWindowParams(
        aggregate.Pos(),
        traits,
        key,
        keyType,
        paramsType,
        sort,
        init,
        update,
        ctx);

    return TSessionTraits{
        .Column = TString(sessionSettingValue->Head().Content()),
        .TimeExtractor = std::move(init),
        .OutputTimeType = sessionTraits.Calculate().Ref().GetTypeAnn(),
        .Timeout = static_cast<ui64>(microseconds),
    };
}

TSessionAggregateLambdas BuildSessionAggregateLambdas(
    const TCoAggregate& aggregate,
    const TVector<TString>& keys,
    const TString& timeColumn,
    TExprContext& ctx)
{
    return {
        NHopping::BuildInitHopLambda(aggregate, ctx),
        NHopping::BuildUpdateHopLambda(aggregate, ctx),
        NHopping::BuildSaveHopLambda(aggregate, ctx),
        NHopping::BuildLoadHopLambda(aggregate, ctx),
        NHopping::BuildMergeHopLambda(aggregate, ctx),
        NHopping::BuildFinishHopLambda(aggregate, keys, timeColumn, ctx),
    };
}

const TTypeAnnotationNode* InferSessionSavedPayloadType(
    const TStructExprType& rowType,
    const TSessionAggregateLambdas& payload,
    TExprContext& ctx,
    TTypeAnnotationContext& types)
{
    auto init = ctx.CopyLambdaWithTypes(*payload.Init);
    if (!UpdateLambdaAllArgumentsTypes(init, {&rowType}, ctx)) {
        return nullptr;
    }

    if (!InstantAnnotateTypes(init, ctx, /*wholeProgram*/ false, types)) {
        return nullptr;
    }

    auto save = ctx.CopyLambdaWithTypes(*payload.Save);
    if (!UpdateLambdaAllArgumentsTypes(save, {init->GetTypeAnn()}, ctx)) {
        return nullptr;
    }

    if (!InstantAnnotateTypes(save, ctx, /*wholeProgram*/ false, types)) {
        return nullptr;
    }

    return save->GetTypeAnn();
}

TSessionCombineLambdas BuildSessionCombineLambdas(
    TPositionHandle pos,
    const TStructExprType& rowType,
    NHopping::TKeysDescription& keys,
    const TSessionTraits& traits,
    const TSessionAggregateLambdas& payload,
    const TTypeAnnotationNode& savedPayloadType,
    TExprContext& ctx,
    TTypeAnnotationContext& types)
{
    auto* timestamp = ctx.MakeType<TDataExprType>(EDataSlot::Timestamp);

    auto* savedSessionType = ctx.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{
        timestamp,
        timestamp,
        &savedPayloadType,
    });

    auto* savedStateType = ctx.MakeType<TListExprType>(savedSessionType);

    const auto combineOutput = BuildAggregateCombineOutput(
        pos,
        keys.GetKeysList(ctx, pos),
        rowType,
        *savedStateType,
        ctx);

    // The accumulator is (group key, session start, session end, working payload).
    // Emit one saved session per row; later combines can merge sessions from different chunks.
    auto buildCombinedRowLambda = BuildLambdaFromSExprFactory(
        R"((
        (let factory (lambda '(
                save
                buildOutput)
            (lambda '(state)
                (Apply buildOutput
                    (Nth state '0)
                    (AsList '(
                        (Nth state '1)
                        (Nth state '2)
                        (Apply save (Nth state '3))))))))
        (return factory)
        ))",
        {
            payload.Save,
            combineOutput.Lambda,
        },
        pos,
        ctx,
        types);

    auto combineLambda = BuildLambdaFromSExprFactory(
        R"((
        (let factory (lambda '(
                column
                timeout
                extractKey
                init
                update
                buildCombinedRow)
            (lambda '(stream)
                (FlatMap
                    (YtflowChunkedForwardList stream)
                    (lambda '(chunk) (block '(
                        (let sorted (Sort
                            chunk
                            (Bool 'true)
                            (lambda '(row) '(
                                (Apply extractKey row)
                                (Member row column)))))
                        (let sessions (Condense1
                            (Iterator sorted)
                            (lambda '(row) '(
                                (Apply extractKey row)
                                (Member row column)
                                (Member row column)
                                (Apply init row)))
                            (lambda '(row state) (Or
                                (AggrNotEquals
                                    (Apply extractKey row)
                                    (Nth state '0))
                                (Greater
                                    (Member row column)
                                    (Unwrap (Add
                                        (Nth state '2)
                                        (Interval timeout))))))
                            (lambda '(row state) '(
                                (Nth state '0)
                                (Nth state '1)
                                (Member row column)
                                (Apply update row (Nth state '3))))))
                        (return (Map sessions buildCombinedRow)))))))))
        (return factory)
        ))",
        {
            ctx.NewAtom(pos, traits.Column),
            ctx.NewAtom(pos, ToString(traits.Timeout)),
            keys.GetKeySelector(ctx, pos, &rowType),
            payload.Init,
            payload.Update,
            buildCombinedRowLambda,
        },
        pos,
        ctx,
        types);

    auto combineStatesLambda = BuildLambdaFromSExprFactory(
        R"((
        (let factory (lambda '(
                column
                timeout
                extractKey
                load
                merge
                buildCombinedRow)
            (lambda '(stream)
                (FlatMap
                    (YtflowChunkedForwardList stream)
                    (lambda '(chunk) (block '(
                        (let partialSessions (FlatMap
                            (Iterator chunk)
                            (lambda '(row) (Map
                                (Member row column)
                                (lambda '(session) '(
                                    (Apply extractKey row)
                                    (Nth session '0)
                                    (Nth session '1)
                                    (Nth session '2)))))))
                        (let sorted (Sort
                            (Collect partialSessions)
                            (Bool 'true)
                            (lambda '(session) '((Nth session '0) (Nth session '1)))))
                        (let sessions (Condense1
                            (Iterator sorted)
                            (lambda '(session) '(
                                (Nth session '0)
                                (Nth session '1)
                                (Nth session '2)
                                (Apply load (Nth session '3))))
                            (lambda '(next state) (Or
                                (AggrNotEquals (Nth next '0) (Nth state '0))
                                (Greater
                                    (Nth next '1)
                                    (Unwrap (Add
                                        (Nth state '2)
                                        (Interval timeout))))))
                            (lambda '(next state) '(
                                (Nth state '0)
                                (Nth state '1)
                                (Max (Nth state '2) (Nth next '2))
                                (Apply merge
                                    (Nth state '3)
                                    (Apply load (Nth next '3)))))))
                        (return (Map sessions buildCombinedRow)))))))))
        (return factory)
        ))",
        {
            ctx.NewAtom(pos, YTFLOW_COMBINED_STATE_FIELD),
            ctx.NewAtom(pos, ToString(traits.Timeout)),
            keys.GetKeySelector(ctx, pos, combineOutput.RowType),
            payload.Load,
            payload.Merge,
            ctx.DeepCopyLambda(*buildCombinedRowLambda),
        },
        pos,
        ctx,
        types);

    return TSessionCombineLambdas{
        std::move(combineLambda),
        std::move(combineStatesLambda),
    };
}

TExprNode::TPtr BuildSessionCombineMap(
    TExprNode::TPtr input,
    TExprNode::TPtr lambda,
    bool allowSourceMapFuse,
    TPositionHandle pos,
    TExprContext& ctx,
    TTypeAnnotationContext& types)
{
    TSyncMap sync;
    auto source = BuildOperationSource(std::move(input), sync, ctx, types);

    TExprNode::TListType settings = {
        ctx.NewList(pos, {ctx.NewAtom(pos, SHUFFLE_BY_MESSAGE_ID_SETTING)}),
    };
    if (allowSourceMapFuse) {
        settings.push_back(ctx.NewList(pos, {
            ctx.NewAtom(pos, ALLOW_SOURCE_MAP_FUSE_SETTING),
        }));
    }

    // clang-format off
    auto operation = Build<TYtflowTransformMap>(ctx, pos)
        .World(MakeSyncNodeFromSyncList(sync, pos, ctx))
        .Sources()
            .Add(std::move(source))
            .Build()
        .Settings(ctx.NewList(pos, std::move(settings)))
        .Lambda(std::move(lambda))
        .GroupByColumns()
            .Build()
        .Done();

    return Build<TYtflowOutput>(ctx, pos)
        .Operation(operation)
        .Settings()
            .Build()
        .OutputIndex()
            .Value(0)
            .Build()
        .Done().Ptr();
    // clang-format on
}

TExprNode::TPtr BuildMergeSessionsLambda(
    TPositionHandle pos,
    const TSessionTraits& traits,
    const TSessionAggregateLambdas& payload,
    TExprContext& ctx,
    TTypeAnnotationContext& types)
{
    return BuildLambdaFromSExprFactory(
        R"((
        (let factory (lambda '(
                timeout
                load
                merge
                save)
            (lambda '(sessions) (block '(
                (let sorted (Sort
                    sessions
                    (Bool 'true)
                    (lambda '(session) (Nth session '0))))
                (let mergedSessions (Condense1
                    (Iterator sorted)
                    (lambda '(session) '(
                        (Nth session '0)
                        (Nth session '1)
                        (Apply load (Nth session '2))))
                    (lambda '(next acc) (Greater
                        (Nth next '0)
                        (Unwrap (Add
                            (Nth acc '1)
                            (Interval timeout)))))
                    (lambda '(next acc) '(
                        (Nth acc '0)
                        (Max (Nth acc '1) (Nth next '1))
                        (Apply merge
                            (Nth acc '2)
                            (Apply load (Nth next '2)))))))
                (return (Collect (Map
                    mergedSessions
                    (lambda '(session) '(
                        (Nth session '0)
                        (Nth session '1)
                        (Apply save (Nth session '2))))))))))))
        (return factory)
        ))",
        {
            ctx.NewAtom(pos, ToString(traits.Timeout)),
            payload.Load,
            payload.Merge,
            payload.Save,
        },
        pos,
        ctx,
        types);
}

const TListExprType* BuildSessionSavedStateType(
    const TTypeAnnotationNode& savedPayloadType,
    TExprContext& ctx)
{
    auto* timestamp = ctx.MakeType<TDataExprType>(EDataSlot::Timestamp);
    return ctx.MakeType<TListExprType>(
        ctx.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{
            timestamp, // startTimestamp
            timestamp, // endTimestamp
            &savedPayloadType,
            timestamp, // timerTriggerTimestamp
        }));
}

TExprNode::TPtr BuildSessionUpdateStateLambda(
    TPositionHandle pos,
    const TSessionTraits& traits,
    const TSessionAggregateLambdas& payload,
    TExprContext& ctx,
    TTypeAnnotationContext& types)
{
    // Keep expired sessions for their timers, but exclude them from further merges.
    // Check incoming sessions against the saved state before merging the batch.
    // A late session ends before every active saved deadline, so overlap depends only
    // on the earliest active saved start.
    // Extensions reuse the wakeup indexed by session start. An earlier start needs
    // a new timer to hold the watermark at the new start, even if the trigger is unchanged.
    return BuildLambdaFromSExprFactory(
        R"((
        (let factory (lambda '(
                column
                timeout
                mergeSessions
                roundUpTimestamp)
            (lambda '(stream saved watermark) (block '(
                (let emptyTimers (List (ListType (TupleType
                    (DataType 'Timestamp)
                    (DataType 'Timestamp)))))
                (let events (Collect stream))
                (return (If
                    (HasItems events)
                    (block '(
                        (let fresh (FlatMap
                            events
                            (lambda '(row) (Member row column))))
                        (let savedSessions (Map
                            saved
                            (lambda '(session) '(
                                (Nth session '0)
                                (Nth session '1)
                                (Nth session '2)))))
                        (let active (lambda '(session) (Greater
                            (Unwrap (Add
                                (Nth session '1)
                                (Interval timeout)))
                            watermark)))
                        (let activeSaved (Filter savedSessions active))
                        (let earliestActiveStart (Fold
                            activeSaved
                            (Nothing (OptionalType (DataType 'Timestamp)))
                            (lambda '(session earliest) (Just (Min
                                (Nth session '0)
                                (Coalesce earliest (Nth session '0)))))))
                        (let accepted (Filter
                            fresh
                            (lambda '(session) (Or
                                (Apply active session)
                                (Coalesce
                                    (GreaterOrEqual
                                        (Unwrap (Add (Nth session '1) (Interval timeout)))
                                        earliestActiveStart)
                                    (Bool 'false))))))
                        (let mergedSessions (Apply mergeSessions
                            (Extend activeSaved accepted)))
                        (let expiredSavedSessions (Filter
                            savedSessions
                            (lambda '(session) (Not (Apply active session)))))
                        (let retainedSessions (Extend expiredSavedSessions mergedSessions))
                        (let wakeups (ToDict
                            saved
                            (lambda '(session) (Nth session '0))
                            (lambda '(session) (Nth session '3))
                            '('Hashed 'One)))
                        (let scheduled (Map
                            retainedSessions
                            (lambda '(session) (block '(
                                (let deadline (Unwrap (Add
                                    (Nth session '1)
                                    (Interval timeout))))
                                (return '(
                                    (Nth session '0)
                                    (Nth session '1)
                                    (Nth session '2)
                                    (Coalesce
                                        (Lookup wakeups (Nth session '0))
                                        (Apply roundUpTimestamp deadline)))))))))
                        (let timers (Map
                            (Filter scheduled
                                (lambda '(session) (Not (Contains wakeups (Nth session '0)))))
                            (lambda '(session) '((Nth session '3) (Nth session '0)))))
                        (return '(scheduled timers))))
                    '(saved emptyTimers))))))))
        (return factory)
        ))",
        {
            ctx.NewAtom(pos, YTFLOW_COMBINED_STATE_FIELD),
            ctx.NewAtom(pos, ToString(traits.Timeout)),
            BuildMergeSessionsLambda(pos, traits, payload, ctx, types),
            BuildRoundUpTimestampLambda(pos, ctx, types),
        },
        pos,
        ctx,
        types);
}

TExprNode::TPtr BuildSessionPostprocessLambda(
    TPositionHandle pos,
    const TSessionTraits& traits,
    const TSessionAggregateLambdas& payload,
    TExprContext& ctx,
    TTypeAnnotationContext& types)
{
    return BuildLambdaFromSExprFactory(
        R"((
        (let factory (lambda '(
                timeout
                load
                finish
                outputTimeType
                roundUpTimestamp)
            (lambda '(key savedState triggerTimestamp) (block '(
                (let deadline (lambda '(session) (Unwrap (Add
                    (Nth session '1)
                    (Interval timeout)))))
                (let ready (lambda '(session) (LessOrEqual
                    (Apply deadline session)
                    triggerTimestamp)))
                (let closed (Filter savedState ready))
                (let remaining (Filter
                    savedState
                    (lambda '(session) (Not (Apply ready session)))))
                (let remainingAndTimers (Fold
                    remaining
                    '(
                        (List (TypeOf savedState))
                        (List (ListType (TupleType
                            (DataType 'Timestamp)
                            (DataType 'Timestamp)))))
                    (lambda '(session acc) (block '(
                        (let keptSessions (Nth acc '0))
                        (let timers (Nth acc '1))
                        (return (If
                            (LessOrEqual (Nth session '3) triggerTimestamp)
                            (block '(
                                (let nextTriggerTimestamp (Apply
                                    roundUpTimestamp
                                    (Apply deadline session)))
                                (return '(
                                    (Append keptSessions '(
                                        (Nth session '0)
                                        (Nth session '1)
                                        (Nth session '2)
                                        nextTriggerTimestamp))
                                    (Append timers '(nextTriggerTimestamp (Nth session '0)))))))
                            '((Append keptSessions session) timers))))))))
                (let remaining (Nth remainingAndTimers '0))
                (let timers (Nth remainingAndTimers '1))
                (let output (Map
                    closed
                    (lambda '(session) '(
                        (Apply finish
                            key
                            (Apply load (Nth session '2))
                            (SafeCast (Nth session '0) outputTimeType))
                        (Nth session '0)))))
                (return '(
                    (Iterator output)
                    remaining
                    (Not (HasItems remaining))
                    timers)))))))
        (return factory)
        ))",
        {
            ctx.NewAtom(pos, ToString(traits.Timeout)),
            payload.Load,
            payload.Finish,
            ExpandType(pos, *traits.OutputTimeType, ctx),
            BuildRoundUpTimestampLambda(pos, ctx, types),
        },
        pos,
        ctx,
        types);
}

} // namespace NYql
