#include "yql_ytflow_provider_impl.h"

#include <yql/essentials/core/yql_execution.h>
#include <yql/essentials/providers/common/transform/yql_exec.h>

#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>


namespace NYql {

using namespace NNodes;


class TYtflowDataSourceExecTransformer: public TExecTransformerBase {
public:
    TYtflowDataSourceExecTransformer(TYtflowState::TPtr state)
        : State_(std::move(state))
    {
#define HANDLER(name) \
    Hndl(&TYtflowDataSourceExecTransformer::Handle##name)

        AddHandler({TYtflowConfigure::CallableName()}, RequireFirst(), HANDLER(Configure));
        AddHandler({TYtflowPersistentSource::CallableName()}, RequireNone(), Pass());

#undef HANDLER
    }

private:
    TStatusCallbackPair HandleConfigure(const TExprNode::TPtr& input, TExprContext& ctx)
    {
        const auto configure = TYtflowConfigure(input);
        State_->Configuration->FreezeZeroVersion();
        if (configure.Arg(2).Cast<TCoAtom>().Value() != "Attr") {
            return ExecPass(input, ctx);
        }

        const auto name = configure.Arg(3).Cast<TCoAtom>().StringValue();
        if (!State_->Configuration->IsRuntime(name)) {
            return ExecPass(input, ctx);
        }

        TMaybe<TString> value;
        if (configure.Args().Count() == 5) {
            value = configure.Arg(4).Cast<TCoAtom>().StringValue();
        }

        if (!State_->Configuration->Dispatch(
            TString(configure.DataSource().Ref().Child(1)->Content()),
            name,
            value,
            NCommon::ISettingDispatcher::EStage::RUNTIME,
            NCommon::GetErrorCallback(input->Pos(), ctx)))
        {
            return SyncError();
        }

        State_->Configuration->PromoteVersion(*input);

        return ExecPass(input, ctx);
    }

    void Rewind() final
    {
        State_->Configuration->ClearVersions();
        TExecTransformerBase::Rewind();
    }

    TYtflowState::TPtr State_;
};


THolder<TExecTransformerBase> CreateYtflowDataSourceExecTransformer(TYtflowState::TPtr state) {
    return MakeHolder<TYtflowDataSourceExecTransformer>(std::move(state));
}

} // namespace NYql
