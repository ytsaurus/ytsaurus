#include "yql_ytflow_provider_impl.h"
#include "yql_ytflow_swift_map.h"
#include "yql_ytflow_utils.h"

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/peephole_opt/yql_opt_peephole_physical.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/core/yql_execution.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_graph_transformer.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>
#include <yql/essentials/providers/common/transform/yql_exec.h>

#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>

#include <library/cpp/yson/writer.h>

#include <util/stream/str.h>

#include <memory>


namespace NYql {

using namespace NNodes;

namespace {

TString SerializeResultPayload(const IYtflowGateway::TResultOutput& payload) {
    TStringStream data;
    NYson::TYsonWriter writer(&data, NYson::EYsonFormat::Binary, NYson::EYsonType::Node, true);
    writer.OnBeginMap();
    writer.OnKeyedItem("Data");
    writer.OnRaw(payload.Data);
    writer.OnKeyedItem("Truncated");
    writer.OnBooleanScalar(payload.Truncated);
    writer.OnEndMap();
    return data.Str();
}

class TExtendImplementationPipelineConfigurator final : public IPipelineConfigurator {
public:
    explicit TExtendImplementationPipelineConfigurator(bool& hasNonDeterministicFunctions)
        : HasNonDeterministicFunctions_(hasNonDeterministicFunctions)
    {}

private:
    void AfterCreate(TTransformationPipeline*) const final {}

    void AfterTypeAnnotation(TTransformationPipeline*) const final {}

    void AfterOptimize(TTransformationPipeline* pipeline) const final {
        pipeline->Add(
            CreateFunctorTransformer(
                [this](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx)
                    -> IGraphTransformer::TStatus {
                    output = NYtflow::NPrivate::SelectExtendImplementation(
                        input,
                        HasNonDeterministicFunctions_,
                        ctx);
                    if (output == input) {
                        return IGraphTransformer::TStatus::Ok;
                    }

                    return IGraphTransformer::TStatus(
                        IGraphTransformer::TStatus::Repeat,
                        true);
                }),
            "YtflowExtendImplementation",
            TIssuesIds::CORE_EXEC);
    }

    bool& HasNonDeterministicFunctions_;
};

} // namespace


class TYtflowDataSinkExecTransformer: public TExecTransformerBase {
public:
    TYtflowDataSinkExecTransformer(TYtflowState::TPtr state)
        : State(std::move(state))
    {
#define HANDLER(name) \
    Hndl(&TYtflowDataSinkExecTransformer::Handle##name)

        AddHandler({TYtflowOutput::CallableName()}, RequireFirst(), Pass());
        AddHandler(
            {TYtflowPersistentSink::CallableName()},
            RequireAllOf({TYtflowPersistentSink::idx_World, TYtflowPersistentSink::idx_Output}),
            Pass());
        AddHandler(
            {
                TYtflowSourceMap::CallableName(),
                TYtflowTransformSourceMap::CallableName(),
                TYtflowTransformMap::CallableName(),
                TYtflowSwiftMap::CallableName(),
                TYtflowExtend::CallableName(),
                TYtflowMap::CallableName(),
                TYtflowHoppingAggregate::CallableName(),
                TYtflowSessionAggregate::CallableName(),
            },
            RequireAllOf({TYtflowOpBase::idx_World, TYtflowOpBase::idx_Sources}),
            HANDLER(OpBase));

        AddHandler(
            {TYtflowResultSink::CallableName()},
            RequireAllOf({TYtflowResultSink::idx_World, TYtflowResultSink::idx_Output}),
            Pass());
        AddHandler(
            {TYtflowPublish::CallableName()},
            RequireFirst(), HANDLER(Publish));
        AddHandler(
            {TYtflowResultRun::CallableName()},
            RequireFirst(), HANDLER(ResultRun));

#undef HANDLER
    }

private:
    TStatus DoPeepHoleOptimization(
        const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx
    ) {
        // NOTE: peephole optimization is tricky - it's not idempotent
        // (applies common opt in earlier stages), so repeat calls should be avoided manually.
        // While doing so, one should not return new nodes with Ok status
        // (Repeat without restart, followed by Ok status is treated similarly),
        // so nodes should be marked with ExecutionComplete, and pipeline should be restarted.

        output = input;

        if (auto iterator = PeepHoleProcessedNodes.find(output.Get());
            iterator != PeepHoleProcessedNodes.end()
        ) {
            PeepHoleProcessedNodes.erase(iterator);

            output->SetState(TExprNode::EState::ExecutionComplete);
            output->SetResult(ctx.NewWorld(output->Pos()));

            return TStatus(TStatus::Repeat, true);
        }

        auto oldState = output->GetState();
        output->SetState(TExprNode::EState::ConstrComplete);

        bool hasNonDeterministicFunctions = false;
        const TExtendImplementationPipelineConfigurator pipelineConfigurator(
            hasNonDeterministicFunctions);
        TPeepholeSettings peepholeSettings;
        peepholeSettings.FinalConfig = &pipelineConfigurator;
        if (auto status = PeepHoleOptimizeNode(
                output, output, ctx,
                *State->Types, nullptr, hasNonDeterministicFunctions, peepholeSettings);
            status != TStatus::Ok
        ) {
            return status;
        }

        output->SetState(oldState);

        PeepHoleProcessedNodes.emplace(output.Get());

        return TStatus::Repeat;
    }

    TStatusCallbackPair HandleOpBase(
        const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx
    ) {
        return SyncStatus(DoPeepHoleOptimization(input, output, ctx));
    }

    TStatusCallbackPair PrepareRun(
        const TExprNode::TPtr& node,
        TExprContext& ctx,
        IYtflowGateway::TRunOptions& options
    ) {
        auto userFilesDownloadFilter = [](const TString& /*url*/) {
            return true;
        };

        TUserDataTable files;
        if (auto statusCallbackPair = NCommon::FreezeUsedFiles(
                *node, files, *State->Types,
                ctx, std::move(userFilesDownloadFilter));
            statusCallbackPair.first != TStatus::Ok
        ) {
            return statusCallbackPair;
        }

        options = IYtflowGateway::TRunOptions()
            .SessionId(State->SessionId)
            .IsResultRun(State->IsResultRun)
            .PublicId(State->Types->TranslateOperationId(node->UniqueId()))
            .Config(State->Configuration->Snapshot())
            .VersionedConfig(State->Configuration)
            .Types(State->Types)
            .UserDataBlocks(std::move(files));

        return SyncStatus(TStatus::Ok);
    }

    TStatusCallbackPair HandlePublish(const TExprNode::TPtr& node, TExprContext& ctx) {
        if (State->IsResultRun) {
            auto issue = TIssue(ctx.GetPosition(node->Pos()),
                "Skipping writes to persistent outputs because the query returns YtFlow results");
            issue.SetCode(TIssuesIds::INFO, TSeverityIds::S_INFO);
            ctx.IssueManager.RaiseIssue(issue);
            return ExecPass(node, ctx);
        }

        IYtflowGateway::TRunOptions options;
        if (auto status = PrepareRun(node, ctx, options); status.first != TStatus::Ok) {
            return status;
        }
        return WrapFuture(
            State->Gateway->Publish(node, options, ctx),
            [state = State] (const IYtflowGateway::TPublishResult& result, const TExprNode::TPtr& input, TExprContext& ctx) {
                if (result.Task) {
                    state->PipelineTasks.push_back(*result.Task);
                }
                return ctx.NewWorld(input->Pos());
            });
    }

    TStatusCallbackPair HandleResultRun(const TExprNode::TPtr& node, TExprContext& ctx) {
        IYtflowGateway::TRunOptions options;
        if (auto status = PrepareRun(node, ctx, options); status.first != TStatus::Ok) {
            return status;
        }

        auto resultSinks = TYtflowResultRun(node).ResultSinks();
        return WrapFutureCallback(
            State->Gateway->ResultRun(node, options, ctx),
            [resultSinks](
                IYtflowGateway::TResultRunOperationResult result, const TExprNode::TPtr& input,
                TExprNode::TPtr& output, TExprContext& ctx
            ) {
                output = input;

                // Publish all payloads together on the run, without modifying its inputs.
                YQL_ENSURE(result.Outputs.size() == resultSinks.Ref().ChildrenSize(), "Unexpected result output count");
                TVector<TExprNode::TPtr> payloads;
                for (const auto& right : resultSinks) {
                    const auto resultSink = right.Cast<TCoRight>()
                        .Input().Cast<TYtflowResultSink>();

                    const auto name = resultSink.OutputName().Value();
                    YQL_ENSURE(result.Outputs.contains(name), "Missing result output: " << name);

                    const auto& payload = result.Outputs.at(name);
                    payloads.push_back(ctx.NewList(resultSink.Pos(), {
                        ctx.NewAtom(resultSink.Pos(), name),
                        ctx.NewAtom(resultSink.Pos(), SerializeResultPayload(payload))
                    }));
                }

                input->SetState(TExprNode::EState::ExecutionComplete);
                input->SetResult(ctx.NewList(input->Pos(), std::move(payloads)));

                return IGraphTransformer::TStatus(IGraphTransformer::TStatus::Ok);
            });
    }

    void Rewind() final {
        TExecTransformerBase::Rewind();

        PeepHoleProcessedNodes.clear();
    }

private:
    TYtflowState::TPtr State;

    TNodeSet PeepHoleProcessedNodes;
};


THolder<TExecTransformerBase> CreateYtflowDataSinkExecTransformer(TYtflowState::TPtr state) {
    return MakeHolder<TYtflowDataSinkExecTransformer>(std::move(state));
}

} // namespace NYql
