#include <yt/yql/providers/ytflow/provider/yql_ytflow_constants.h>
#include <yt/yql/providers/ytflow/provider/yql_ytflow_provider.h>
#include <yt/yql/providers/ytflow/provider/yql_ytflow_provider_impl.h>
#include <yt/yql/providers/ytflow/provider/yql_ytflow_session_aggregate.h>

#include <yt/yql/providers/ytflow/comp_nodes/mkql_ytflow_chunked_forward_list.h>
#include <yt/yql/providers/ytflow/gateway/yql_ytflow_mkql_compiler.h>
#include <yt/yql/providers/yt/lib/lambda_builder/lambda_builder.h>

#include <yql/essentials/core/peephole_opt/yql_opt_peephole_physical.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>
#include <util/string/cast.h>

#include <utility>


namespace NYql::NYtflow::NTest {
namespace {

using namespace NNodes;

constexpr ui64 operator""_s(unsigned long long value)
{
    return TDuration::Seconds(value).MicroSeconds();
}

constexpr ui64 operator""_ms(unsigned long long value)
{
    return TDuration::MilliSeconds(value).MicroSeconds();
}

constexpr ui64 operator""_us(unsigned long long value)
{
    return static_cast<ui64>(value);
}

struct TInputRow {
    TString Key;
    ui64 Time = 0;
    ui64 Value = 0;
};

struct TSession {
    ui64 Start = 0;
    ui64 End = 0;
    ui64 Sum = 0;

    bool operator==(const TSession&) const = default;
};

struct TCombinedRow {
    TString Key;
    TVector<TSession> Sessions;

    bool operator==(const TCombinedRow&) const = default;
};

struct TPersistedSession {
    ui64 Start = 0;
    ui64 End = 0;
    ui64 Sum = 0;
    ui64 Wakeup = 0;

    bool operator==(const TPersistedSession&) const = default;
};

struct TTimer {
    ui64 TriggerTimestamp = 0;
    ui64 EventTimestamp = 0;

    bool operator==(const TTimer&) const = default;
};

struct TOutputRow {
    TString Key;
    ui64 Time = 0;
    ui64 Sum = 0;
    ui64 EventTimestamp = 0;

    bool operator==(const TOutputRow&) const = default;
};

struct TUpdateResult {
    TVector<TPersistedSession> State;
    TVector<TTimer> Timers;

    bool operator==(const TUpdateResult&) const = default;
};

struct TPostprocessResult {
    TVector<TOutputRow> Rows;
    TVector<TPersistedSession> State;
    bool CleanupState = false;
    TVector<TTimer> Timers;

    bool operator==(const TPostprocessResult&) const = default;
};

class TSessionAggregateTestSetup {
public:
    TSessionAggregateTestSetup(ui64 gap, bool useNonIdentitySaveLoadLambdas)
    {
        auto state = MakeIntrusive<TYtflowState>();
        state->Types = &Types_;
        state->Configuration = MakeIntrusive<TYtflowConfiguration>();

        Types_.LangVer = MakeLangVersion(2025, 4);
        Types_.AddDataSink(YtflowProviderName, CreateYtflowDataSink(state));

        auto aggregateLambda = BuildLambdaFromSExprFactory(
            R"((
            (let factory (lambda '(gap) (lambda '() (block '(
                (let rowType (StructType
                    '('key (DataType 'String))
                    '('time (DataType 'Timestamp))
                    '('value (DataType 'Uint64))))
                (let trait (AggregationTraits rowType
                    (lambda '(row) (Member row 'value))
                    (lambda '(row state) (Add state (Member row 'value)))
                    (lambda '(state) state)
                    (lambda '(state) state)
                    (lambda '(left right) (Add left right))
                    (lambda '(state) state)
                    (Uint64 '0)))
                (let session (SessionWindowTraits (ListType rowType) (Void)
                    (lambda '(row) (Member row 'time))
                    (lambda '(prev curr)
                        (And
                            (AggrNotEquals curr prev)
                            (Coalesce
                                (< gap (If (< prev curr) (- curr prev) (- prev curr)))
                                (Bool 'true))))))
                (return (Aggregate
                    (List (ListType rowType))
                    '('key 'time)
                    '('('sum trait))
                    '('('session '('time session))))))))))
            (return factory)
            ))",
            {MakeLiteral("Interval", gap)},
            Pos_,
            Ctx_,
            Types_);

        Aggregate_ = TCoLambda(aggregateLambda).Body().Ptr();

        if (useNonIdentitySaveLoadLambdas) {
            auto trait = TCoAggregate(Aggregate_).Handlers().Item(0).Trait();

            auto save = BuildLambdaFromSExprFactory(R"((
                (return (lambda '() (lambda '(state) '(state (Uint32 '42)))))
            ))", {}, Pos_, Ctx_, Types_);

            auto load = BuildLambdaFromSExprFactory(R"((
                (return (lambda '() (lambda '(state) (Nth state '0))))
            ))", {}, Pos_, Ctx_, Types_);

            auto children = trait.Ref().ChildrenList();
            children[TCoAggregationTraits::idx_SaveHandler] = std::move(save);
            children[TCoAggregationTraits::idx_LoadHandler] = std::move(load);

            Aggregate_ = Ctx_.ReplaceNode(
                std::move(Aggregate_), trait.Ref(), Ctx_.ChangeChildren(trait.Ref(), std::move(children)));
        }

        YQL_ENSURE(InstantAnnotateTypes(Aggregate_, Ctx_, false, Types_),
            << Ctx_.IssueManager.GetIssues().ToString());

        auto traits = ExtractSessionTraits(TCoAggregate(Aggregate_), Ctx_);
        YQL_ENSURE(traits, << Ctx_.IssueManager.GetIssues().ToString());
        YQL_ENSURE(traits->Timeout == gap);

        Traits_ = std::move(*traits);

        RowType_ = Aggregate_->Head().GetTypeAnn()
            ->Cast<TListExprType>()->GetItemType()
            ->Cast<TStructExprType>();

        Payload_ = BuildSessionAggregateLambdas(
            TCoAggregate(Aggregate_), {"key"}, Traits_.Column, Ctx_);

        YQL_ENSURE(UpdateLambdaAllArgumentsTypes(Payload_.Init, {RowType_}, Ctx_));
        YQL_ENSURE(InstantAnnotateTypes(Payload_.Init, Ctx_, false, Types_),
            << Ctx_.IssueManager.GetIssues().ToString());
        YQL_ENSURE(UpdateLambdaAllArgumentsTypes(Payload_.Save, {Payload_.Init->GetTypeAnn()}, Ctx_));
        YQL_ENSURE(InstantAnnotateTypes(Payload_.Save, Ctx_, false, Types_),
            << Ctx_.IssueManager.GetIssues().ToString());

        auto* timestamp = Ctx_.MakeType<TDataExprType>(EDataSlot::Timestamp);
        auto* sessionType = Ctx_.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{
            timestamp,
            timestamp,
            Payload_.Save->GetTypeAnn(),
        });

        CombinedStateType_ = Ctx_.MakeType<TListExprType>(sessionType);
        CombinedRowType_ = Ctx_.MakeType<TStructExprType>(TVector<const TItemExprType*>{
            Ctx_.MakeType<TItemExprType>("key", RowType_->FindItemType("key")),
            Ctx_.MakeType<TItemExprType>(YTFLOW_COMBINED_STATE_FIELD, CombinedStateType_),
        });

        PersistedStateType_ = Ctx_.MakeType<TListExprType>(Ctx_.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{
            timestamp,
            timestamp,
            Payload_.Save->GetTypeAnn(),
            timestamp,
        }));
    }

protected:
    TExprNode::TPtr MakeLiteral(TStringBuf type, ui64 value)
    {
        return MakeLiteral(type, ToString(value));
    }

    TExprNode::TPtr MakeLiteral(TStringBuf type, TStringBuf value)
    {
        return Ctx_.NewCallable(Pos_, type, {Ctx_.NewAtom(Pos_, value)});
    }

    TExprNode::TPtr MakeList(const TTypeAnnotationNode* itemType, TExprNode::TListType items)
    {
        if (items.empty()) {
            auto* listType = Ctx_.MakeType<TListExprType>(itemType);
            return Ctx_.NewCallable(Pos_, "List", {ExpandType(Pos_, *listType, Ctx_)});
        }

        return Ctx_.NewCallable(Pos_, "AsList", std::move(items));
    }

    TExprNode::TPtr MakeSavedPayload(ui64 sum)
    {
        auto payload = Ctx_.NewCallable(Pos_, "AsStruct", {
            Ctx_.NewList(Pos_, {Ctx_.NewAtom(Pos_, "sum"), MakeLiteral("Uint64", sum)}),
        });
        return Ctx_.NewCallable(Pos_, "Apply", {Payload_.Save, std::move(payload)});
    }

    TExprNode::TPtr MakeCombinedRows(const TVector<TCombinedRow>& input)
    {
        TExprNode::TListType rows;
        for (const auto& row : input) {
            TExprNode::TListType sessions;
            for (const auto& session : row.Sessions) {
                sessions.push_back(Ctx_.NewList(Pos_, {
                    MakeLiteral("Timestamp", session.Start),
                    MakeLiteral("Timestamp", session.End),
                    MakeSavedPayload(session.Sum),
                }));
            }

            rows.push_back(Ctx_.NewCallable(Pos_, "AsStruct", {
                Ctx_.NewList(Pos_, {Ctx_.NewAtom(Pos_, "key"), MakeLiteral("String", row.Key)}),
                Ctx_.NewList(Pos_, {
                    Ctx_.NewAtom(Pos_, YTFLOW_COMBINED_STATE_FIELD),
                    MakeList(CombinedStateType_->GetItemType(), std::move(sessions)),
                }),
            }));
        }

        return MakeList(CombinedRowType_, std::move(rows));
    }

    static TString ReadString(const NUdf::TUnboxedValuePod& value)
    {
        auto string = value.AsStringRef();
        return TString(string.Data(), string.Size());
    }

    template <typename TCheck>
    void Evaluate(const TExprNode::TPtr& expression, TCheck check)
    {
        Ctx_.Step.Repeat(TExprStep::ExpandApplyForLambdas);
        auto root = expression;
        YQL_ENSURE(InstantAnnotateTypes(root, Ctx_, false, Types_),
            << Ctx_.IssueManager.GetIssues().ToString());

        bool hasNonDeterministicFunctions = false;
        YQL_ENSURE(PeepHoleOptimizeNode(root, root, Ctx_, Types_, nullptr, hasNonDeterministicFunctions) ==
            IGraphTransformer::TStatus::Ok, << Ctx_.IssueManager.GetIssues().ToString());

        using namespace NKikimr::NMiniKQL;

        TScopedAlloc alloc(__LOCATION__);

        NCommon::TMkqlCommonCallableCompiler compiler;
        TYtflowConfiguration config;
        RegisterYtflowMkqlCompiler(compiler, Types_, config);

        auto registry = CreateFunctionRegistry(CreateBuiltinRegistry());
        TLambdaBuilder builder(registry.Get(), alloc, nullptr,
            CreateDefaultRandomProvider(), CreateDefaultTimeProvider());

        auto runtime = builder.BuildLambda(compiler, root, Ctx_);

        auto factory = [] (NKikimr::NMiniKQL::TCallable& callable, const TComputationNodeFactoryContext& ctx) {
            if (callable.GetType()->GetName() == "YtflowChunkedForwardList") {
                return WrapYtflowChunkedForwardList(callable, ctx);
            }
            return GetBuiltinFactory()(callable, ctx);
        };

        TExploringNodeVisitor explorer;
        auto graph = builder.BuildGraph(
            factory,
            NUdf::EValidateMode::None,
            NUdf::EValidatePolicy::Exception,
            /*optLLVM*/ "OFF",
            EGraphPerProcess::Single,
            explorer,
            runtime);

        check(graph->GetValue());
    }

    TExprContext Ctx_;
    TTypeAnnotationContextPtr TypesHolder_ = MakeIntrusive<TTypeAnnotationContext>();
    TTypeAnnotationContext& Types_ = *TypesHolder_;
    const TPositionHandle Pos_;
    TExprNode::TPtr Aggregate_;
    const TStructExprType* RowType_ = nullptr;
    const TStructExprType* CombinedRowType_ = nullptr;
    const TListExprType* CombinedStateType_ = nullptr;
    const TListExprType* PersistedStateType_ = nullptr;
    TSessionTraits Traits_;
    TSessionAggregateLambdas Payload_;
};

class TSessionCombineTestSetup : public TSessionAggregateTestSetup {
public:
    TSessionCombineTestSetup(ui64 gap, bool useNonIdentitySaveLoadLambdas)
        : TSessionAggregateTestSetup(gap, useNonIdentitySaveLoadLambdas)
    {
        auto aggregate = TCoAggregate(Aggregate_);
        NHopping::TKeysDescription keys(*RowType_, aggregate.Keys(), Traits_.Column);
        Combine_ = BuildSessionCombineLambdas(
            Pos_, *RowType_, keys, Traits_, Payload_, *Payload_.Save->GetTypeAnn(), Ctx_, Types_);

        YQL_ENSURE(UpdateLambdaAllArgumentsTypes(
            Combine_.CombineRowsLambda, {Ctx_.MakeType<TStreamExprType>(RowType_)}, Ctx_));
        YQL_ENSURE(InstantAnnotateTypes(Combine_.CombineRowsLambda, Ctx_, false, Types_),
            << Ctx_.IssueManager.GetIssues().ToString());

        YQL_ENSURE(UpdateLambdaAllArgumentsTypes(
            Combine_.CombineStatesLambda, {Ctx_.MakeType<TStreamExprType>(CombinedRowType_)}, Ctx_));
        YQL_ENSURE(InstantAnnotateTypes(Combine_.CombineStatesLambda, Ctx_, false, Types_),
            << Ctx_.IssueManager.GetIssues().ToString());
    }

    TVector<TCombinedRow> CombineRows(const TVector<TInputRow>& input)
    {
        TExprNode::TListType rows;
        for (const auto& row : input) {
            rows.push_back(Ctx_.NewCallable(Pos_, "AsStruct", {
                Ctx_.NewList(Pos_, {Ctx_.NewAtom(Pos_, "key"), MakeLiteral("String", row.Key)}),
                Ctx_.NewList(Pos_, {Ctx_.NewAtom(Pos_, "time"), MakeLiteral("Timestamp", row.Time)}),
                Ctx_.NewList(Pos_, {Ctx_.NewAtom(Pos_, "value"), MakeLiteral("Uint64", row.Value)}),
            }));
        }

        return ExecuteCombine(Combine_.CombineRowsLambda, MakeList(RowType_, std::move(rows)));
    }

    TVector<TCombinedRow> CombineStates(const TVector<TCombinedRow>& input)
    {
        return ExecuteCombine(Combine_.CombineStatesLambda, MakeCombinedRows(input));
    }

private:
    TVector<TCombinedRow> ExecuteCombine(const TExprNode::TPtr& combine, TExprNode::TPtr input)
    {
        auto collect = BuildLambdaFromSExprFactory(
            R"((
            (let factory (lambda '(combine column load)
                (lambda '(stream)
                    (Collect (Map (Apply combine stream)
                        (lambda '(row) '(
                            (Member row 'key)
                            (Map (Member row column)
                                (lambda '(session) '(
                                    (Nth session '0)
                                    (Nth session '1)
                                    (Member (Apply load (Nth session '2)) 'sum)))))))))))
            (return factory)
            ))",
            {
                combine,
                Ctx_.NewAtom(Pos_, YTFLOW_COMBINED_STATE_FIELD),
                Payload_.Load,
            },
            Pos_,
            Ctx_,
            Types_);

        auto applied = Ctx_.NewCallable(Pos_, "Apply", {
            std::move(collect),
            Ctx_.NewCallable(Pos_, "Iterator", {std::move(input)}),
        });

        TVector<TCombinedRow> result;
        Evaluate(applied, [&] (const NUdf::TUnboxedValue& value) {
            auto rows = value.GetListIterator();
            NUdf::TUnboxedValue row;
            while (rows.Next(row)) {
                TCombinedRow combinedRow{
                    .Key = ReadString(row.GetElement(0)),
                    .Sessions = {},
                };

                auto sessions = row.GetElement(1).GetListIterator();
                NUdf::TUnboxedValue session;
                while (sessions.Next(session)) {
                    combinedRow.Sessions.push_back({
                        .Start = session.GetElement(0).Get<ui64>(),
                        .End = session.GetElement(1).Get<ui64>(),
                        .Sum = session.GetElement(2).Get<ui64>(),
                    });
                }

                result.push_back(std::move(combinedRow));
            }
        });

        return result;
    }

    TSessionCombineLambdas Combine_{};
};

class TSessionStateTestSetup : public TSessionAggregateTestSetup {
public:
    TSessionStateTestSetup(ui64 gap, bool useNonIdentitySaveLoadLambdas)
        : TSessionAggregateTestSetup(gap, useNonIdentitySaveLoadLambdas)
    {
        YQL_ENSURE(BuildSessionSavedStateType(*Payload_.Save->GetTypeAnn(), Ctx_) == PersistedStateType_);
        Update_ = BuildSessionUpdateStateLambda(Pos_, Traits_, Payload_, Ctx_, Types_);
        Postprocess_ = BuildSessionPostprocessLambda(Pos_, Traits_, Payload_, Ctx_, Types_);

        auto* timestamp = Ctx_.MakeType<TDataExprType>(EDataSlot::Timestamp);
        YQL_ENSURE(UpdateLambdaAllArgumentsTypes(Update_, {
            Ctx_.MakeType<TStreamExprType>(CombinedRowType_), PersistedStateType_, timestamp,
        }, Ctx_));
        YQL_ENSURE(InstantAnnotateTypes(Update_, Ctx_, false, Types_),
            << Ctx_.IssueManager.GetIssues().ToString());

        YQL_ENSURE(UpdateLambdaAllArgumentsTypes(Postprocess_, {
            RowType_->FindItemType("key"), PersistedStateType_, timestamp,
        }, Ctx_));
        YQL_ENSURE(InstantAnnotateTypes(Postprocess_, Ctx_, false, Types_),
            << Ctx_.IssueManager.GetIssues().ToString());

        LoadState_ = BuildLambdaFromSExprFactory(
            R"((
            (let factory (lambda '(load)
                (lambda '(state)
                    (Map state (lambda '(session) '(
                        (Nth session '0)
                        (Nth session '1)
                        (Member (Apply load (Nth session '2)) 'sum)
                        (Nth session '3)))))))
            (return factory)
            ))",
            {Payload_.Load},
            Pos_,
            Ctx_,
            Types_);
    }

    TUpdateResult Update(
        const TVector<TCombinedRow>& input,
        const TVector<TPersistedSession>& saved,
        ui64 watermark)
    {
        for (const auto& row : input) {
            YQL_ENSURE(row.Key == input.front().Key, "Update input must contain only one key");
        }

        auto lambda = BuildLambdaFromSExprFactory(
            R"((
            (let factory (lambda '(update loadState)
                (lambda '(stream saved watermark) (block '(
                    (let result (Apply update stream saved watermark))
                    (return '(
                        (Apply loadState (Nth result '0))
                        (Nth result '1))))))))
            (return factory)
            ))",
            {Update_, LoadState_},
            Pos_,
            Ctx_,
            Types_);

        auto applied = Ctx_.NewCallable(Pos_, "Apply", {
            std::move(lambda),
            Ctx_.NewCallable(Pos_, "Iterator", {MakeCombinedRows(input)}),
            MakeState(saved),
            MakeLiteral("Timestamp", watermark),
        });

        TUpdateResult result;
        Evaluate(applied, [&] (const NUdf::TUnboxedValue& value) {
            result.State = ReadState(value.GetElement(0));
            result.Timers = ReadTimers(value.GetElement(1));
        });

        return result;
    }

    TPostprocessResult Postprocess(
        TStringBuf key,
        const TVector<TPersistedSession>& saved,
        ui64 timerTimestamp)
    {
        auto lambda = BuildLambdaFromSExprFactory(
            R"((
            (let factory (lambda '(postprocess loadState)
                (lambda '(key saved timer) (block '(
                    (let result (Apply postprocess key saved timer))
                    (return '(
                        (Collect (Map (Nth result '0)
                            (lambda '(item) (block '(
                                (let row (Nth item '0))
                                (return '(
                                    (Member row 'key)
                                    (Member row 'time)
                                    (Member row 'sum)
                                    (Nth item '1))))))))
                        (Apply loadState (Nth result '1))
                        (Nth result '2)
                        (Nth result '3))))))))
            (return factory)
            ))",
            {Postprocess_, LoadState_},
            Pos_,
            Ctx_,
            Types_);

        auto applied = Ctx_.NewCallable(Pos_, "Apply", {
            std::move(lambda),
            MakeLiteral("String", key),
            MakeState(saved),
            MakeLiteral("Timestamp", timerTimestamp),
        });

        TPostprocessResult result;
        Evaluate(applied, [&] (const NUdf::TUnboxedValue& value) {
            auto rows = value.GetElement(0).GetListIterator();
            NUdf::TUnboxedValue row;
            while (rows.Next(row)) {
                result.Rows.push_back({
                    .Key = ReadString(row.GetElement(0)),
                    .Time = row.GetElement(1).Get<ui64>(),
                    .Sum = row.GetElement(2).Get<ui64>(),
                    .EventTimestamp = row.GetElement(3).Get<ui64>(),
                });
            }

            result.State = ReadState(value.GetElement(1));
            result.CleanupState = value.GetElement(2).Get<bool>();
            result.Timers = ReadTimers(value.GetElement(3));
        });

        return result;
    }

private:
    TExprNode::TPtr MakeState(const TVector<TPersistedSession>& saved)
    {
        TExprNode::TListType sessions;
        for (const auto& session : saved) {
            sessions.push_back(Ctx_.NewList(Pos_, {
                MakeLiteral("Timestamp", session.Start),
                MakeLiteral("Timestamp", session.End),
                MakeSavedPayload(session.Sum),
                MakeLiteral("Timestamp", session.Wakeup),
            }));
        }
        return MakeList(PersistedStateType_->GetItemType(), std::move(sessions));
    }

    static TVector<TPersistedSession> ReadState(const NUdf::TUnboxedValuePod& value)
    {
        TVector<TPersistedSession> result;
        auto sessions = value.GetListIterator();
        NUdf::TUnboxedValue session;
        while (sessions.Next(session)) {
            result.push_back({
                .Start = session.GetElement(0).Get<ui64>(),
                .End = session.GetElement(1).Get<ui64>(),
                .Sum = session.GetElement(2).Get<ui64>(),
                .Wakeup = session.GetElement(3).Get<ui64>(),
            });
        }
        return result;
    }

    static TVector<TTimer> ReadTimers(const NUdf::TUnboxedValuePod& value)
    {
        TVector<TTimer> result;
        auto timers = value.GetListIterator();
        NUdf::TUnboxedValue timer;
        while (timers.Next(timer)) {
            result.push_back({
                .TriggerTimestamp = timer.GetElement(0).Get<ui64>(),
                .EventTimestamp = timer.GetElement(1).Get<ui64>(),
            });
        }
        return result;
    }

    TExprNode::TPtr Update_;
    TExprNode::TPtr Postprocess_;
    TExprNode::TPtr LoadState_;
};

class TSessionCombineRowsTest : public testing::TestWithParam<bool> {
};

TEST_P(TSessionCombineRowsTest, EmptyInput)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());

    EXPECT_TRUE(setup.CombineRows({}).empty());
}

TEST_P(TSessionCombineRowsTest, SingleRow)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TInputRow> input = {
        {.Key = "carol", .Time = 100_s, .Value = 5},
    };
    const TVector<TCombinedRow> expected = {
        {
            .Key = "carol",
            .Sessions = {{.Start = 100_s, .End = 100_s, .Sum = 5}},
        },
    };

    EXPECT_EQ(setup.CombineRows(input), expected);
}

TEST_P(TSessionCombineRowsTest, SortsRowsAndSeparatesKeys)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TInputRow> input = {
        {.Key = "bob", .Time = 11_s, .Value = 3},
        {.Key = "alice", .Time = 31_s, .Value = 5},
        {.Key = "alice", .Time = 1_s, .Value = 2},
        {.Key = "bob", .Time = 1_s, .Value = 7},
        {.Key = "alice", .Time = 11_s, .Value = 4},
        {.Key = "alice", .Time = 21_s, .Value = 6},
        {.Key = "alice", .Time = 60_s, .Value = 8},
    };
    const TVector<TCombinedRow> expected = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 1_s, .End = 31_s, .Sum = 17}},
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 60_s, .End = 60_s, .Sum = 8}},
        },
        {
            .Key = "bob",
            .Sessions = {{.Start = 1_s, .End = 11_s, .Sum = 10}},
        },
    };

    EXPECT_EQ(setup.CombineRows(input), expected);
}

TEST_P(TSessionCombineRowsTest, SplitsOnlyWhenGapExceeded)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TInputRow> input = {
        {.Key = "alice", .Time = 10_s, .Value = 1},
        {.Key = "alice", .Time = 20_s, .Value = 2},
        {.Key = "alice", .Time = 31_s, .Value = 4},
        {.Key = "alice", .Time = 41_s, .Value = 8},
        {.Key = "alice", .Time = 52_s, .Value = 16},
    };
    const TVector<TCombinedRow> expected = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 10_s, .End = 20_s, .Sum = 3}},
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 31_s, .End = 41_s, .Sum = 12}},
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 52_s, .End = 52_s, .Sum = 16}},
        },
    };

    EXPECT_EQ(setup.CombineRows(input), expected);
}

TEST_P(TSessionCombineRowsTest, DuplicateRowsContributeToSum)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TInputRow> input = {
        {.Key = "alice", .Time = 10_s, .Value = 2},
        {.Key = "alice", .Time = 10_s, .Value = 2},
        {.Key = "alice", .Time = 11_s, .Value = 7},
    };
    const TVector<TCombinedRow> expected = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 10_s, .End = 11_s, .Sum = 11}},
        },
    };

    EXPECT_EQ(setup.CombineRows(input), expected);
}

TEST_P(TSessionCombineRowsTest, ZeroGapMergesOnlyEqualTimestamps)
{
    TSessionCombineTestSetup setup(/*gap*/ 0_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TInputRow> input = {
        {.Key = "alice", .Time = 11_s, .Value = 2},
        {.Key = "alice", .Time = 10_s, .Value = 3},
        {.Key = "alice", .Time = 11_s, .Value = 5},
        {.Key = "alice", .Time = 12_s, .Value = 7},
    };
    const TVector<TCombinedRow> expected = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 10_s, .End = 10_s, .Sum = 3}},
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 11_s, .End = 11_s, .Sum = 7}},
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 12_s, .End = 12_s, .Sum = 7}},
        },
    };

    EXPECT_EQ(setup.CombineRows(input), expected);
}

INSTANTIATE_TEST_SUITE_P(SaveLoadLambdas, TSessionCombineRowsTest, testing::Bool());

class TSessionCombineStatesTest : public testing::TestWithParam<bool> {
};

TEST_P(TSessionCombineStatesTest, EmptyInput)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());

    EXPECT_TRUE(setup.CombineStates({}).empty());
}

TEST_P(TSessionCombineStatesTest, EmptySessionLists)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {.Key = "alice", .Sessions = {}},
        {.Key = "bob", .Sessions = {}},
    };

    EXPECT_TRUE(setup.CombineStates(input).empty());
}

TEST_P(TSessionCombineStatesTest, SingleSession)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "carol",
            .Sessions = {{.Start = 100_s, .End = 105_s, .Sum = 9}},
        },
    };

    EXPECT_EQ(setup.CombineStates(input), input);
}

TEST_P(TSessionCombineStatesTest, SortsSessionsAndSeparatesKeys)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "bob",
            .Sessions = {
                {.Start = 100_s, .End = 105_s, .Sum = 4},
                {.Start = 1_s, .End = 2_s, .Sum = 3},
            },
        },
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 30_s, .End = 35_s, .Sum = 5},
                {.Start = 1_s, .End = 5_s, .Sum = 7},
            },
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 15_s, .End = 20_s, .Sum = 11}},
        },
        {
            .Key = "bob",
            .Sessions = {{.Start = 12_s, .End = 20_s, .Sum = 13}},
        },
    };
    const TVector<TCombinedRow> expected = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 1_s, .End = 35_s, .Sum = 23}},
        },
        {
            .Key = "bob",
            .Sessions = {{.Start = 1_s, .End = 20_s, .Sum = 16}},
        },
        {
            .Key = "bob",
            .Sessions = {{.Start = 100_s, .End = 105_s, .Sum = 4}},
        },
    };

    EXPECT_EQ(setup.CombineStates(input), expected);
}

TEST_P(TSessionCombineStatesTest, NestedSessionsDoNotShortenEnd)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 1_s, .End = 30_s, .Sum = 2}},
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 5_s, .End = 6_s, .Sum = 3}},
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 40_s, .End = 45_s, .Sum = 5}},
        },
    };
    const TVector<TCombinedRow> expected = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 1_s, .End = 45_s, .Sum = 10}},
        },
    };

    EXPECT_EQ(setup.CombineStates(input), expected);
}

TEST_P(TSessionCombineStatesTest, EqualStartsAndDuplicatesContributeToSum)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 10_s, .End = 20_s, .Sum = 2},
                {.Start = 10_s, .End = 15_s, .Sum = 3},
            },
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 10_s, .End = 20_s, .Sum = 2}},
        },
        {
            .Key = "bob",
            .Sessions = {{.Start = 10_s, .End = 20_s, .Sum = 11}},
        },
    };
    const TVector<TCombinedRow> expected = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 10_s, .End = 20_s, .Sum = 7}},
        },
        {
            .Key = "bob",
            .Sessions = {{.Start = 10_s, .End = 20_s, .Sum = 11}},
        },
    };

    EXPECT_EQ(setup.CombineStates(input), expected);
}

TEST_P(TSessionCombineStatesTest, BridgeMergesSeveralSessions)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 45_s, .End = 50_s, .Sum = 5},
                {.Start = 1_s, .End = 5_s, .Sum = 2},
            },
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 25_s, .End = 30_s, .Sum = 3}},
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 15_s, .End = 40_s, .Sum = 7}},
        },
    };
    const TVector<TCombinedRow> expected = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 1_s, .End = 50_s, .Sum = 17}},
        },
    };

    EXPECT_EQ(setup.CombineStates(input), expected);
}

TEST_P(TSessionCombineStatesTest, SplitsOnlyWhenGapExceeded)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 1_s, .End = 5_s, .Sum = 1},
                {.Start = 15_s, .End = 20_s, .Sum = 2},
                {.Start = 31_s, .End = 35_s, .Sum = 4},
                {.Start = 45_s, .End = 46_s, .Sum = 8},
            },
        },
    };
    const TVector<TCombinedRow> expected = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 1_s, .End = 20_s, .Sum = 3}},
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 31_s, .End = 46_s, .Sum = 12}},
        },
    };

    EXPECT_EQ(setup.CombineStates(input), expected);
}

TEST_P(TSessionCombineStatesTest, ZeroGapMergesOverlappingAndTouchingSessions)
{
    TSessionCombineTestSetup setup(/*gap*/ 0_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 10_s, .End = 20_s, .Sum = 2},
                {.Start = 15_s, .End = 18_s, .Sum = 3},
                {.Start = 20_s, .End = 25_s, .Sum = 5},
                {.Start = 26_s, .End = 30_s, .Sum = 7},
            },
        },
    };
    const TVector<TCombinedRow> expected = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 10_s, .End = 25_s, .Sum = 10}},
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 26_s, .End = 30_s, .Sum = 7}},
        },
    };

    EXPECT_EQ(setup.CombineStates(input), expected);
}

TEST_P(TSessionCombineStatesTest, MergesResultsOfIndependentRowCombines)
{
    TSessionCombineTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    auto first = setup.CombineRows({
        {.Key = "alice", .Time = 1_s, .Value = 2},
        {.Key = "alice", .Time = 21_s, .Value = 3},
        {.Key = "bob", .Time = 1_s, .Value = 5},
    });
    auto second = setup.CombineRows({
        {.Key = "alice", .Time = 11_s, .Value = 7},
        {.Key = "bob", .Time = 11_s, .Value = 11},
    });
    first.insert(first.end(), second.begin(), second.end());
    const TVector<TCombinedRow> expected = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 1_s, .End = 21_s, .Sum = 12}},
        },
        {
            .Key = "bob",
            .Sessions = {{.Start = 1_s, .End = 11_s, .Sum = 16}},
        },
    };

    EXPECT_EQ(setup.CombineStates(first), expected);
}

INSTANTIATE_TEST_SUITE_P(SaveLoadLambdas, TSessionCombineStatesTest, testing::Bool());

class TSessionUpdateTest : public testing::TestWithParam<bool> {
};

TEST_P(TSessionUpdateTest, EmptyInputPreservesStateUntilTimer)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TPersistedSession> saved = {
        {.Start = 10_s, .End = 20_s, .Sum = 7, .Wakeup = 30_s},
    };
    const TUpdateResult expected = {.State = saved, .Timers = {}};

    EXPECT_EQ(setup.Update({}, saved, /*watermark*/ 100_s), expected);
    EXPECT_EQ(setup.Update({}, {}, /*watermark*/ 100_s), TUpdateResult{});
}

TEST_P(TSessionUpdateTest, EmptySessionListPreservesState)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {.Key = "alice", .Sessions = {}},
    };
    const TVector<TPersistedSession> saved = {
        {.Start = 10_s, .End = 20_s, .Sum = 7, .Wakeup = 30_s},
    };
    const TUpdateResult expected = {.State = saved, .Timers = {}};

    EXPECT_EQ(setup.Update(input, saved, /*watermark*/ 100_s), expected);
}

TEST_P(TSessionUpdateTest, CreatesSortedSessionsAndTimers)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 100_s, .End = 105_s, .Sum = 5},
                {.Start = 10_s, .End = 20_s, .Sum = 2},
            },
        },
        {
            .Key = "alice",
            .Sessions = {{.Start = 30_s, .End = 40_s, .Sum = 3}},
        },
    };
    const TUpdateResult expected = {
        .State = {
            {.Start = 10_s, .End = 40_s, .Sum = 5, .Wakeup = 50_s},
            {.Start = 100_s, .End = 105_s, .Sum = 5, .Wakeup = 115_s},
        },
        .Timers = {
            {.TriggerTimestamp = 50_s, .EventTimestamp = 10_s},
            {.TriggerTimestamp = 115_s, .EventTimestamp = 100_s},
        },
    };

    EXPECT_EQ(setup.Update(input, /*saved*/ {}, /*watermark*/ 0_s), expected);
}

TEST_P(TSessionUpdateTest, ExtendingEndReusesOutstandingWakeup)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 21_s, .End = 21_s, .Sum = 3}},
        },
    };
    const TVector<TPersistedSession> saved = {
        {.Start = 1_s, .End = 11_s, .Sum = 2, .Wakeup = 21_s},
    };
    const TUpdateResult expected = {
        .State = {{.Start = 1_s, .End = 21_s, .Sum = 5, .Wakeup = 21_s}},
        .Timers = {},
    };

    EXPECT_EQ(setup.Update(input, saved, /*watermark*/ 0_s), expected);
}

TEST_P(TSessionUpdateTest, EarlierStartRegistersNewWatermarkHold)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 10_s, .End = 10_s, .Sum = 3}},
        },
    };
    const TVector<TPersistedSession> saved = {
        {.Start = 20_s, .End = 30_s, .Sum = 2, .Wakeup = 40_s},
    };
    const TUpdateResult expected = {
        .State = {{.Start = 10_s, .End = 30_s, .Sum = 5, .Wakeup = 40_s}},
        .Timers = {{.TriggerTimestamp = 40_s, .EventTimestamp = 10_s}},
    };

    EXPECT_EQ(setup.Update(input, saved, /*watermark*/ 0_s), expected);
}

TEST_P(TSessionUpdateTest, BridgeDoesNotMergeExpiredSavedSession)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 20_s, .End = 20_s, .Sum = 5}},
        },
    };
    const TVector<TPersistedSession> saved = {
        {.Start = 10_s, .End = 10_s, .Sum = 2, .Wakeup = 20_s},
        {.Start = 30_s, .End = 30_s, .Sum = 3, .Wakeup = 40_s},
        {.Start = 100_s, .End = 100_s, .Sum = 7, .Wakeup = 110_s},
    };
    const TUpdateResult expected = {
        .State = {
            {.Start = 10_s, .End = 10_s, .Sum = 2, .Wakeup = 20_s},
            {.Start = 20_s, .End = 30_s, .Sum = 8, .Wakeup = 40_s},
            {.Start = 100_s, .End = 100_s, .Sum = 7, .Wakeup = 110_s},
        },
        .Timers = {{.TriggerTimestamp = 40_s, .EventTimestamp = 20_s}},
    };

    EXPECT_EQ(setup.Update(input, saved, /*watermark*/ 25_s), expected);
}

TEST_P(TSessionUpdateTest, FullyLateMergeRestoresSeparateSavedSessions)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 20_s, .End = 20_s, .Sum = 7}},
        },
    };
    const TVector<TPersistedSession> saved = {
        {.Start = 10_s, .End = 10_s, .Sum = 2, .Wakeup = 20_s},
        {.Start = 30_s, .End = 30_s, .Sum = 3, .Wakeup = 40_s},
    };
    const TUpdateResult expected = {.State = saved, .Timers = {}};

    EXPECT_EQ(setup.Update(input, saved, /*watermark*/ 40_s), expected);
}

TEST_P(TSessionUpdateTest, RestoresLatePrefixWithoutDuplicatingActiveSuffix)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 20_s, .End = 20_s, .Sum = 7},
                {.Start = 105_s, .End = 105_s, .Sum = 11},
                {.Start = 200_s, .End = 200_s, .Sum = 13},
            },
        },
    };
    const TVector<TPersistedSession> saved = {
        {.Start = 10_s, .End = 10_s, .Sum = 2, .Wakeup = 20_s},
        {.Start = 30_s, .End = 30_s, .Sum = 3, .Wakeup = 40_s},
        {.Start = 100_s, .End = 100_s, .Sum = 5, .Wakeup = 110_s},
    };
    const TUpdateResult expected = {
        .State = {
            {.Start = 10_s, .End = 10_s, .Sum = 2, .Wakeup = 20_s},
            {.Start = 30_s, .End = 30_s, .Sum = 3, .Wakeup = 40_s},
            {.Start = 100_s, .End = 105_s, .Sum = 16, .Wakeup = 110_s},
            {.Start = 200_s, .End = 200_s, .Sum = 13, .Wakeup = 210_s},
        },
        .Timers = {{.TriggerTimestamp = 210_s, .EventTimestamp = 200_s}},
    };

    EXPECT_EQ(setup.Update(input, saved, /*watermark*/ 40_s), expected);
}

TEST_P(TSessionUpdateTest, RejectsFreshSessionAtWatermarkBoundaryBeforeBatchMerge)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 20_s, .End = 30_s, .Sum = 5},
                {.Start = 35_s, .End = 35_s, .Sum = 3},
            },
        },
    };
    const TUpdateResult accepted = {
        .State = {{.Start = 20_s, .End = 35_s, .Sum = 8, .Wakeup = 45_s}},
        .Timers = {{.TriggerTimestamp = 45_s, .EventTimestamp = 20_s}},
    };
    const TUpdateResult late = {
        .State = {{.Start = 35_s, .End = 35_s, .Sum = 3, .Wakeup = 45_s}},
        .Timers = {{.TriggerTimestamp = 45_s, .EventTimestamp = 35_s}},
    };

    EXPECT_EQ(setup.Update(input, /*saved*/ {}, /*watermark*/ 39_s), accepted);
    EXPECT_EQ(setup.Update(input, /*saved*/ {}, /*watermark*/ 40_s), late);

    std::swap(input.front().Sessions[0], input.front().Sessions[1]);
    EXPECT_EQ(setup.Update(input, /*saved*/ {}, /*watermark*/ 39_s), accepted);
    EXPECT_EQ(setup.Update(input, /*saved*/ {}, /*watermark*/ 40_s), late);
}

TEST_P(TSessionUpdateTest, LateFreshSessionsCanJoinActiveSavedSession)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 89_s, .End = 89_s, .Sum = 3},
                {.Start = 95_s, .End = 95_s, .Sum = 5},
            },
        },
    };
    const TVector<TPersistedSession> saved = {
        {.Start = 93_s, .End = 93_s, .Sum = 2, .Wakeup = 103_s},
    };
    const TUpdateResult expected = {
        .State = {{.Start = 89_s, .End = 95_s, .Sum = 10, .Wakeup = 105_s}},
        .Timers = {{.TriggerTimestamp = 105_s, .EventTimestamp = 89_s}},
    };
    const TUpdateResult withoutSaved = {
        .State = {{.Start = 95_s, .End = 95_s, .Sum = 5, .Wakeup = 105_s}},
        .Timers = {{.TriggerTimestamp = 105_s, .EventTimestamp = 95_s}},
    };

    EXPECT_EQ(setup.Update(input, /*saved*/ {}, /*watermark*/ 100_s), withoutSaved);
    EXPECT_EQ(setup.Update(input, saved, /*watermark*/ 100_s), expected);

    std::swap(input.front().Sessions[0], input.front().Sessions[1]);
    EXPECT_EQ(setup.Update(input, /*saved*/ {}, /*watermark*/ 100_s), withoutSaved);
    EXPECT_EQ(setup.Update(input, saved, /*watermark*/ 100_s), expected);
}

TEST_P(TSessionUpdateTest, RejectsLateSessionThatCannotJoinSavedSession)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 89_s, .End = 89_s, .Sum = 3},
                {.Start = 95_s, .End = 95_s, .Sum = 5},
            },
        },
    };
    const TVector<TPersistedSession> saved = {
        {.Start = 100_s, .End = 100_s, .Sum = 2, .Wakeup = 110_s},
    };
    const TUpdateResult expected = {
        .State = {{.Start = 95_s, .End = 100_s, .Sum = 7, .Wakeup = 110_s}},
        .Timers = {{.TriggerTimestamp = 110_s, .EventTimestamp = 95_s}},
    };

    EXPECT_EQ(setup.Update(input, saved, /*watermark*/ 100_s), expected);

    std::swap(input.front().Sessions[0], input.front().Sessions[1]);
    EXPECT_EQ(setup.Update(input, saved, /*watermark*/ 100_s), expected);
}

TEST_P(TSessionUpdateTest, LateSessionBridgesActiveSavedSessions)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {{.Start = 99_s, .End = 99_s, .Sum = 5}},
        },
    };
    const TVector<TPersistedSession> saved = {
        {.Start = 95_s, .End = 95_s, .Sum = 2, .Wakeup = 105_s},
        {.Start = 108_s, .End = 108_s, .Sum = 3, .Wakeup = 118_s},
    };
    const TUpdateResult expected = {
        .State = {{.Start = 95_s, .End = 108_s, .Sum = 10, .Wakeup = 105_s}},
        .Timers = {},
    };

    EXPECT_EQ(setup.Update(input, saved, /*watermark*/ 100_s), expected);
}

TEST_P(TSessionUpdateTest, ZeroGapMergesOnlyMatchingTimestamps)
{
    TSessionStateTestSetup setup(/*gap*/ 0_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 10_s, .End = 10_s, .Sum = 2},
                {.Start = 10_s, .End = 10_s, .Sum = 3},
                {.Start = 11_s, .End = 11_s, .Sum = 5},
            },
        },
    };
    const TUpdateResult expected = {
        .State = {
            {.Start = 10_s, .End = 10_s, .Sum = 5, .Wakeup = 10_s},
            {.Start = 11_s, .End = 11_s, .Sum = 5, .Wakeup = 11_s},
        },
        .Timers = {
            {.TriggerTimestamp = 10_s, .EventTimestamp = 10_s},
            {.TriggerTimestamp = 11_s, .EventTimestamp = 11_s},
        },
    };

    EXPECT_EQ(setup.Update(input, /*saved*/ {}, /*watermark*/ 9_s), expected);
}

INSTANTIATE_TEST_SUITE_P(SaveLoadLambdas, TSessionUpdateTest, testing::Bool());

class TSessionPostprocessTest : public testing::TestWithParam<bool> {
};

TEST_P(TSessionPostprocessTest, EmptyStateRequestsCleanup)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TPostprocessResult expected = {
        .Rows = {},
        .State = {},
        .CleanupState = true,
        .Timers = {},
    };

    EXPECT_EQ(setup.Postprocess("alice", /*saved*/ {}, /*timerTimestamp*/ 1_s), expected);
}

TEST_P(TSessionPostprocessTest, BeforeDeadlinePreservesState)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TPersistedSession> saved = {
        {.Start = 10_s, .End = 20_s, .Sum = 7, .Wakeup = 30_s},
    };
    const TPostprocessResult expected = {
        .Rows = {},
        .State = saved,
        .CleanupState = false,
        .Timers = {},
    };

    EXPECT_EQ(setup.Postprocess("alice", saved, /*timerTimestamp*/ 29_s), expected);
}

TEST_P(TSessionPostprocessTest, ClosesAtExactDeadlineAndDoesNotEmitTwice)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TPersistedSession> saved = {
        {.Start = 10_s, .End = 20_s, .Sum = 7, .Wakeup = 30_s},
    };
    const TPostprocessResult expected = {
        .Rows = {{.Key = "alice", .Time = 10_s, .Sum = 7, .EventTimestamp = 10_s}},
        .State = {},
        .CleanupState = true,
        .Timers = {},
    };

    auto closed = setup.Postprocess("alice", saved, /*timerTimestamp*/ 30_s);
    ASSERT_EQ(closed, expected);

    const TPostprocessResult repeated = {
        .Rows = {},
        .State = {},
        .CleanupState = true,
        .Timers = {},
    };

    EXPECT_EQ(setup.Postprocess("alice", closed.State, /*timerTimestamp*/ 30_s), repeated);
}

TEST_P(TSessionPostprocessTest, ClosesReadySessionsAndPreservesRemaining)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TPersistedSession> saved = {
        {.Start = 10_s, .End = 20_s, .Sum = 2, .Wakeup = 30_s},
        {.Start = 40_s, .End = 50_s, .Sum = 3, .Wakeup = 60_s},
        {.Start = 70_s, .End = 80_s, .Sum = 5, .Wakeup = 90_s},
    };
    const TPostprocessResult expected = {
        .Rows = {
            {.Key = "bob", .Time = 10_s, .Sum = 2, .EventTimestamp = 10_s},
            {.Key = "bob", .Time = 40_s, .Sum = 3, .EventTimestamp = 40_s},
        },
        .State = {{.Start = 70_s, .End = 80_s, .Sum = 5, .Wakeup = 90_s}},
        .CleanupState = false,
        .Timers = {},
    };

    EXPECT_EQ(setup.Postprocess("bob", saved, /*timerTimestamp*/ 60_s), expected);
}

TEST_P(TSessionPostprocessTest, RearmsOnlyElapsedWakeupsAndIgnoresObsoleteTimer)
{
    TSessionStateTestSetup setup(/*gap*/ 10_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TPersistedSession> saved = {
        {.Start = 1_s, .End = 35_s, .Sum = 7, .Wakeup = 11_s},
        {.Start = 100_s, .End = 105_s, .Sum = 2, .Wakeup = 115_s},
    };
    const TPostprocessResult expected = {
        .Rows = {},
        .State = {
            {.Start = 1_s, .End = 35_s, .Sum = 7, .Wakeup = 45_s},
            {.Start = 100_s, .End = 105_s, .Sum = 2, .Wakeup = 115_s},
        },
        .CleanupState = false,
        .Timers = {{.TriggerTimestamp = 45_s, .EventTimestamp = 1_s}},
    };

    auto rearmed = setup.Postprocess("alice", saved, /*timerTimestamp*/ 11_s);
    ASSERT_EQ(rearmed, expected);

    const TPostprocessResult obsolete = {
        .Rows = {},
        .State = rearmed.State,
        .CleanupState = false,
        .Timers = {},
    };

    EXPECT_EQ(setup.Postprocess("alice", rearmed.State, /*timerTimestamp*/ 11_s), obsolete);
}

TEST_P(TSessionPostprocessTest, ZeroGapClosesAtLastEventTime)
{
    TSessionStateTestSetup setup(/*gap*/ 0_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TPersistedSession> saved = {
        {.Start = 1_s, .End = 1_s, .Sum = 3, .Wakeup = 1_s},
    };
    const TPostprocessResult expected = {
        .Rows = {{.Key = "alice", .Time = 1_s, .Sum = 3, .EventTimestamp = 1_s}},
        .State = {},
        .CleanupState = true,
        .Timers = {},
    };

    EXPECT_EQ(setup.Postprocess("alice", saved, /*timerTimestamp*/ 1_s), expected);
}

INSTANTIATE_TEST_SUITE_P(SaveLoadLambdas, TSessionPostprocessTest, testing::Bool());

class TSessionTimerRoundingTest : public testing::TestWithParam<bool> {
};

TEST_P(TSessionTimerRoundingTest, UpdateRoundsOnlyFractionalDeadlinesUp)
{
    TSessionStateTestSetup setup(/*gap*/ 1_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TCombinedRow> input = {
        {
            .Key = "alice",
            .Sessions = {
                {.Start = 1_s, .End = 1_s, .Sum = 2},
                {.Start = 4_s + 1_us, .End = 4_s + 1_us, .Sum = 3},
            },
        },
    };
    const TUpdateResult expected = {
        .State = {
            {.Start = 1_s, .End = 1_s, .Sum = 2, .Wakeup = 2_s},
            {.Start = 4_s + 1_us, .End = 4_s + 1_us, .Sum = 3, .Wakeup = 6_s},
        },
        .Timers = {
            {.TriggerTimestamp = 2_s, .EventTimestamp = 1_s},
            {.TriggerTimestamp = 6_s, .EventTimestamp = 4_s + 1_us},
        },
    };

    EXPECT_EQ(setup.Update(input, /*saved*/ {}, /*watermark*/ 0_s), expected);
}

TEST_P(TSessionTimerRoundingTest, PostprocessRoundsDeadlineUpAndPreservesEventTime)
{
    const ui64 start = 1_s + 1_us;
    const ui64 end = 2500_ms + 1_us;
    TSessionStateTestSetup setup(/*gap*/ 1_s, /*useNonIdentitySaveLoadLambdas*/ GetParam());
    const TVector<TPersistedSession> saved = {
        {.Start = start, .End = end, .Sum = 3, .Wakeup = 3_s},
    };
    const TPostprocessResult expected = {
        .Rows = {},
        .State = {{.Start = start, .End = end, .Sum = 3, .Wakeup = 4_s}},
        .CleanupState = false,
        .Timers = {{.TriggerTimestamp = 4_s, .EventTimestamp = start}},
    };

    auto rearmed = setup.Postprocess("alice", saved, /*timerTimestamp*/ 3_s);
    ASSERT_EQ(rearmed, expected);

    const TPostprocessResult closed = {
        .Rows = {{.Key = "alice", .Time = start, .Sum = 3, .EventTimestamp = start}},
        .State = {},
        .CleanupState = true,
        .Timers = {},
    };

    EXPECT_EQ(setup.Postprocess("alice", rearmed.State, /*timerTimestamp*/ 4_s), closed);
}

INSTANTIATE_TEST_SUITE_P(SaveLoadLambdas, TSessionTimerRoundingTest, testing::Bool());

} // namespace
} // namespace NYql::NYtflow::NTest
