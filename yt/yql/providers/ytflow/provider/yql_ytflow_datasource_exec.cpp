#include "yql_ytflow_provider_impl.h"

#include <yql/essentials/core/yql_execution.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>
#include <yql/essentials/providers/common/schema/expr/yql_expr_schema.h>
#include <yql/essentials/providers/common/transform/yql_exec.h>
#include <yql/essentials/providers/result/expr_nodes/yql_res_expr_nodes.h>

#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>

#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/yson/writer.h>

#include <util/generic/algorithm.h>
#include <util/stream/str.h>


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
        AddHandler({TPull::CallableName()}, RequireFirst(), HANDLER(Pull));
        AddHandler({TYtflowResultOutput::CallableName()}, RequireFirst(), HANDLER(ResultOutput));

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

    TStatusCallbackPair HandleResultOutput(const TExprNode::TPtr& node, TExprContext&) {
        const auto output = TYtflowResultOutput(node);
        const auto& results = output.Run().Ref().GetResult();
        YQL_ENSURE(results.IsList(), "Ytflow result run payload is not ready");

        const auto items = results.Children();
        const auto item = FindIf(items, [&] (const TExprNode::TPtr& candidate) {
            return candidate->Head().Content() == output.OutputName().Value();
        });
        YQL_ENSURE(item != items.end(), "Missing ytflow result output: " << output.OutputName().Value());

        node->SetResult((*item)->TailPtr());
        node->SetState(TExprNode::EState::ExecutionComplete);
        return SyncStatus(TStatus::Ok);
    }

    TStatusCallbackPair HandlePull(const TExprNode::TPtr& node, TExprContext& ctx) {
        const auto pull = TPull(node);
        const auto fillSettings = NCommon::GetFillSettings(*node);
        if (fillSettings.Format != IDataProvider::EResultFormat::Yson) {
            ctx.AddError(TIssue(
                ctx.GetPosition(node->Pos()),
                "Ytflow results support only YSON format"));

            return SyncStatus(TStatus::Error);
        }

        auto result = NYT::TNode::CreateMap();
        if (!fillSettings.Discard) {
            const auto& input = pull.Input().Ref();
            YQL_ENSURE(input.HasResult(), "Ytflow result payload is not ready");

            const auto& inputResult = input.GetResult();
            YQL_ENSURE(inputResult.IsAtom(), "Expected Ytflow result payload to be an atom containing YSON");

            const auto columns = NCommon::GetResOrPullColumnHints(*node);
            const TColumnOrder columnOrder(columns);

            const TTypeAnnotationNode* type = input.GetTypeAnn();
            const auto* itemType = type->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();

            TVector<ui32> columnPositions;
            for (const auto& [logicalColumnName, physicalColumnName] : columnOrder) {
                const auto position = itemType->FindItem(physicalColumnName);
                YQL_ENSURE(position, "Unknown result column: " << physicalColumnName);

                columnPositions.push_back(*position);
            }

            auto payload = NYT::NodeFromYsonString(inputResult.Content());
            auto truncated = payload["Truncated"].AsBool();

            TStringStream data;
            NYson::TYsonWriter writer(&data, NYson::EYsonFormat::Binary);
            writer.OnBeginList();

            const auto rowsLimit = fillSettings.RowsLimitPerWrite;
            const auto bytesLimit = fillSettings.AllResultsBytesLimit;
            ui64 count = 0;
            for (const auto& row : payload["Data"].AsList()) {
                if (rowsLimit && count >= *rowsLimit) {
                    truncated = true;
                    break;
                }

                if (bytesLimit && data.Str().size() >= *bytesLimit) {
                    truncated = true;
                    break;
                }

                auto rowInColumnOrder = row;
                if (!columnPositions.empty()) {
                    rowInColumnOrder = NYT::TNode::CreateList();
                    for (const auto columnPosition : columnPositions) {
                        rowInColumnOrder.Add(row.AsList().at(columnPosition));
                    }
                }

                writer.OnListItem();
                writer.OnRaw(NYT::NodeToYsonString(rowInColumnOrder, NYson::EYsonFormat::Binary));
                ++count;
            }

            writer.OnEndList();
            result["Data"] = NYT::NodeFromYsonString(data.Str());
            result["Truncated"] = truncated;

            if (NCommon::HasResOrPullOption(*node, "type")) {
                TStringStream typeData;
                NYson::TYsonWriter typeWriter(&typeData, NYson::EYsonFormat::Binary);
                NCommon::WriteResOrPullType(typeWriter, type, columnOrder);

                result["Type"] = NYT::NodeFromYsonString(typeData.Str());
            }
        }

        node->SetResult(ctx.NewAtom(
            node->Pos(),
            NYT::NodeToYsonString(result, NCommon::GetYsonFormat(fillSettings))));

        node->SetState(TExprNode::EState::ExecutionComplete);

        return SyncStatus(TStatus::Ok);
    }

    TYtflowState::TPtr State_;
};


THolder<TExecTransformerBase> CreateYtflowDataSourceExecTransformer(TYtflowState::TPtr state) {
    return MakeHolder<TYtflowDataSourceExecTransformer>(std::move(state));
}

} // namespace NYql
