#include "yql_ytflow_provider_impl.h"

#include <yql/essentials/core/yql_expr_optimize.h>

#include <yql/essentials/providers/common/provider/yql_provider_names.h>

#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>

namespace NYql {

using namespace NNodes;

class TYtflowEpochTransformer : public TSyncTransformerBase
{
public:
    explicit TYtflowEpochTransformer(TYtflowState::TPtr state)
        : State_(std::move(state))
    { }

private:
    const TYtflowState::TPtr State_;

    TStatus DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) final
    {
        output = input;
        if (ctx.Step.IsDone(TExprStep::Epochs)) {
            return TStatus::Ok;
        }

        auto settings = TOptimizeExprSettings(State_->Types);
        settings.VisitChanges = true;
        return OptimizeExpr(input, output, [] (const TExprNode::TPtr& node, TExprContext& ctx) {
            if (TCoConfigure::Match(node.Get()) &&
                TCoDataSource::Match(node->Child(TCoConfigure::idx_DataSource)) &&
                node->Child(TCoConfigure::idx_DataSource)->Head().Content() == YtflowProviderName)
            {
                return ctx.RenameNode(*node, TYtflowConfigure::CallableName());
            }
            return node;
        }, ctx, settings);
    }

    void Rewind() final
    { }
};

THolder<IGraphTransformer> CreateYtflowEpochTransformer(TYtflowState::TPtr state)
{
    return MakeHolder<TYtflowEpochTransformer>(std::move(state));
}

} // namespace NYql
