#include "internal_api_service.h"

#include "bootstrap.h"
#include "dynamic_config_manager.h"
#include "private.h"

#include <yt/yt/server/lib/cypress_proxy/config.h>

#include <yt/yt/ytlib/api/internal_proxy/export_queue.h>
#include <yt/yt/ytlib/api/internal_proxy/internal_api_service_proxy.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/queue_client/protobuf_helpers.h>

#include <yt/yt/ytlib/tablet_client/master_tablet_service_proxy.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/rpc/helpers.h>
#include <yt/yt/core/rpc/service_detail.h>

namespace NYT::NCypressProxy {

using namespace NApi;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NInternalProxy;
using namespace NObjectClient;
using namespace NQueueClient;
using namespace NRpc;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NYPath;

////////////////////////////////////////////////////////////////////////////////

class TInternalApiService
    : public TServiceBase
{
public:
    TInternalApiService(
        IBootstrap* bootstrap,
        IChannelPtr localChannel)
        : TServiceBase(
            bootstrap->GetInvoker("InternalApiService"),
            TInternalApiServiceProxy::GetDescriptor(),
            CypressProxyLogger().WithTag("Component", "InternalApiService"),
            TServiceOptions{.Authenticator = bootstrap->GetNativeAuthenticator()})
        , Bootstrap_(bootstrap)
        , LocalChannel_(std::move(localChannel))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetTableBalancingAttributes)
            .SetHeavy(true)
            .SetCancelable(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ExportQueueIntoStaticTable)
            .SetHeavy(true)
            .SetCancelable(true));
    }

private:
    IBootstrap* const Bootstrap_;
    const IChannelPtr LocalChannel_;

    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, GetTableBalancingAttributes)
    {
        THROW_ERROR_EXCEPTION_UNLESS(request->has_cell_tag(), "External master cell tag is required");
        auto externalCellTag = FromProto<TCellTag>(request->cell_tag());
        context->AnnotateRequest()
            .With("ExternalCellTag", externalCellTag)
            .With("TableCount", request->table_ids_size())
            .With("FetchBalancingAttributes", request->fetch_balancing_attributes())
            .With("FetchStatistics", request->fetch_statistics());

        TMasterTabletServiceProxy proxy(Bootstrap_->GetNativeConnection()->GetMasterChannelOrThrow(
            EMasterChannelKind::Follower,
            externalCellTag));
        auto nativeRequest = proxy.GetTableBalancingAttributes();
        nativeRequest->SetResponseHeavy(true);
        nativeRequest->SetTimeout(context->GetTimeout());
        SetAuthenticationIdentity(nativeRequest, context->GetAuthenticationIdentity());

        nativeRequest->Swap(request);

        auto nativeResponse = WaitFor(nativeRequest->Invoke())
            .ValueOrThrow();
        response->Swap(nativeResponse.Get());
        context->AnnotateResponse()
            .With("TableCount", response->tables_size());
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueueClient::NProto, ExportQueueIntoStaticTable)
    {
        auto queuePath = FromProto<TYPath>(request->queue_path());
        auto exportDirectory = FromProto<TYPath>(request->export_directory());
        auto lastExportedChunkIds = FromProto<THashMap<i64, TChunkId>>(request->last_exported_chunk_ids());
        auto startOffsets = FromProto<THashMap<i64, i64>>(request->start_offsets());
        auto startTimestamp = FromProto<TTimestamp>(request->start_timestamp());
        auto schedule = TQueueExportSchedule(TDuration::Zero());
        FromProto(&schedule, request->schedule());

        TExportQueueIntoStaticTableOptions options;
        options.TransactionId = FromProto<TTransactionId>(request->transaction_id());
        options.TableCountLimit = YT_OPTIONAL_FROM_PROTO(*request, table_count_limit);
        options.ExportTtl = FromProto<TDuration>(request->export_ttl());
        options.OutputTableNamePattern = request->output_table_name_pattern();
        options.UseUpperBoundForTableNames = request->use_upper_bound_for_table_names();
        options.EnableExportFromQueueWithHunks = request->enable_export_from_queue_with_hunks();

        context->AnnotateRequest()
            .With("QueuePath", queuePath)
            .With("ExportDirectory", exportDirectory)
            .With("StartTimestamp", startTimestamp)
            .With("Schedule", schedule)
            .With("TransactionId", options.TransactionId)
            .With("TableCountLimit", options.TableCountLimit);

        // TODO(danilalexeev): Remove this check once the cypress proxy channel is not retriable by default.
        // NB: Export is not idempotent, so it must not be retried by the channel.
        if (context->RequestHeader().retry()) {
            THROW_ERROR_EXCEPTION("Queue export request cannot be retried");
        }

        // NB: Route Cypress requests through this cypress proxy to resolve Sequoia nodes.
        auto clientOptions = NNative::TClientOptions::FromAuthenticationIdentity(context->GetAuthenticationIdentity());
        clientOptions.CypressProxyChannelOverride = LocalChannel_;
        auto client = Bootstrap_->GetNativeConnection()->CreateNativeClient(clientOptions);

        auto result = WaitFor(NInternalProxy::ExportQueueIntoStaticTable(
            std::move(client),
            Bootstrap_->GetDynamicConfigManager()->GetConfig()->QueueExport,
            queuePath,
            exportDirectory,
            std::move(lastExportedChunkIds),
            std::move(startOffsets),
            startTimestamp,
            std::move(schedule),
            std::move(options),
            Logger
                .WithTag("RequestId", context->GetRequestId())))
            .ValueOrThrow();

        ToProto(response->mutable_tables(), result.Tables);
        response->set_has_more(result.HasMore);
        response->set_prepared_table_count(result.PreparedTableCount);
        ToProto(response->mutable_tablet_offset_mismatch_errors(), result.TabletOffsetMismatchErrors);

        context->AnnotateResponse()
            .With("TableCount", result.Tables.size())
            .With("PreparedTableCount", result.PreparedTableCount)
            .With("HasMore", result.HasMore);
        context->Reply();
    }
};

////////////////////////////////////////////////////////////////////////////////

IServicePtr CreateInternalApiService(
    IBootstrap* bootstrap,
    IChannelPtr localChannel)
{
    return New<TInternalApiService>(
        bootstrap,
        std::move(localChannel));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressProxy
