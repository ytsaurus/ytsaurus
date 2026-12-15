#include "query_service.h"

#include "host.h"
#include "query_execution.h"
#include "query_progress.h"
#include "query_registry.h"

#include <yt/chyt/client/query_service_proxy.h>

#include <yt/yt/core/actions/current_invoker.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/rpc/service_detail.h>

namespace NYT::NClickHouseServer {

using namespace NConcurrency;
using namespace NProto;
using namespace NRpc;
using namespace NRpc::NProto;

////////////////////////////////////////////////////////////////////////////////

class TQueryService
    : public TServiceBase
{
public:
    TQueryService(THost* host, IInvokerPtr invoker)
        : TServiceBase(
            std::move(invoker),
            TQueryServiceProxy::GetDescriptor(),
            ClickHouseYtLogger())
        , Host_(host)
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ExecuteQuery).SetCancelable(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetQueryProgress));
    }

private:
    THost* const Host_;

    DECLARE_RPC_SERVICE_METHOD(NProto, ExecuteQuery)
    {
        const auto& user = context->GetAuthenticationIdentity().User;
        auto queryId = FromProto<TQueryId>(request->query_id());

        context->AnnotateRequest()
            .With("QueryId", queryId)
            .With("Query", request->chyt_request().query())
            .With("RowCountLimit", request->row_count_limit());

        ToProto(response->mutable_query_id(), queryId);

        TQueryExecutionOptions options{
            .Query = request->chyt_request().query(),
            .User = user,
            .QueryId = queryId,
            .AnnotateResultSchemaWithNativeTypes = request->annotate_result_schema_with_native_types(),
        };
        for (const auto& [key, value] : request->chyt_request().settings()) {
            options.Settings.emplace_back(key, value);
        }
        if (request->has_parent_transaction_id()) {
            options.ParentTransactionId = FromProto<NTransactionClient::TTransactionId>(request->parent_transaction_id());
        }
        if (request->has_row_count_limit()) {
            options.RowCountLimit = request->row_count_limit();
        }

        auto execution = CreateQueryExecution(Host_, std::move(options));
        context->SubscribeCanceled(BIND([weakExecution = MakeWeak(execution)] (const TError& /*error*/) {
            if (auto execution = weakExecution.Lock()) {
                execution->Cancel();
            }
        }).Via(GetCurrentInvoker()));

        auto rowsetsOrError = execution->Execute();

        if (rowsetsOrError.IsOK()) {
            context->AnnotateResponse()
                .With("ResultCount", rowsetsOrError.Value().size());
            std::vector<TSharedRef> attachments;
            for (auto& rowset : rowsetsOrError.Value()) {
                attachments.push_back(std::move(rowset.Rowset));
                response->add_is_truncated(rowset.IsTruncated);
            }
            response->Attachments() = std::move(attachments);
        } else {
            context->AnnotateResponse()
                .With("Error", rowsetsOrError);
            ToProto(response->mutable_error(), rowsetsOrError);
        }

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, GetQueryProgress)
    {
        auto queryId = FromProto<TQueryId>(request->query_id());

        context->AnnotateRequest()
            .With("QueryId", queryId);

        auto finishedCount = 0;
        auto additionalQueryIds = WaitFor(Host_->GetQueryRegistry()->GetAdditionalQueryIds(queryId)).ValueOrThrow();
        if (additionalQueryIds.empty()) {
            additionalQueryIds.push_back(queryId);
        }
        response->mutable_multi_progress()->set_queries_count(additionalQueryIds.size());
        for (const auto& additionalQueryId : additionalQueryIds) {
            auto queryProgress = WaitFor(Host_->GetQueryRegistry()->GetQueryProgress(additionalQueryId)).ValueOrThrow();
            if (queryProgress && queryProgress->TotalProgress.Finished) {
                ++finishedCount;
            }
            ToProto(response->mutable_multi_progress()->mutable_progresses()->Add(), additionalQueryId, queryProgress);
        }
        if (response->multi_progress().progresses().size() > 0) {
            context->AnnotateResponse()
                .With("ProgressCount", response->multi_progress().progresses().size())
                .With("FinishedCount", finishedCount);
        } else {
            context->AnnotateResponse()
                .With("ProgressFound", false);
        }

        context->Reply();
    }
};

////////////////////////////////////////////////////////////////////////////////

IServicePtr CreateQueryService(THost* host, const IInvokerPtr& invoker)
{
    return New<TQueryService>(host, invoker);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
