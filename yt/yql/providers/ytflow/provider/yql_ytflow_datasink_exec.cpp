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

namespace NYql {

using namespace NNodes;

namespace {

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
            },
            RequireAllOf({TYtflowOpBase::idx_World, TYtflowOpBase::idx_Sources}),
            HANDLER(OpBase));

        AddHandler({TYtflowPublish::CallableName()}, RequireFirst(), HANDLER(Publish));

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

    TStatusCallbackPair HandlePublish(const TExprNode::TPtr& node, TExprContext& ctx) {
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

        auto options = IYtflowGateway::TRunOptions()
            .SessionId(State->SessionId)
            .PublicId(State->Types->TranslateOperationId(node->UniqueId()))
            .Config(State->Configuration->Snapshot())
            .VersionedConfig(State->Configuration)
            .Types(State->Types)
            .UserDataBlocks(std::move(files));

        return WrapFutureCallback(
            State->Gateway->Run(node, options, ctx),
            [](
                NCommon::TOperationResult /*result*/, const TExprNode::TPtr& input,
                TExprNode::TPtr& output, TExprContext& ctx
            ) {
                output = input;

                input->SetState(TExprNode::EState::ExecutionComplete);
                input->SetResult(ctx.NewWorld(input->Pos()));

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
