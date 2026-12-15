#include "proxy_service.h"

#include "private.h"
#include "query_tracker_proxy.h"

#include <yt/yt/server/lib/component_state_checker/state_checker.h>

#include <yt/yt/ytlib/query_tracker_client/proto/query_tracker_service.pb.h>

#include <yt/yt/ytlib/query_tracker_client/query_tracker_service_proxy.h>

#include <yt/yt/client/api/rpc_proxy/helpers.h>

#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

namespace NYT::NQueryTracker {

using namespace NApi;
using namespace NConcurrency;
using namespace NQueryTrackerClient;
using namespace NRpc;
using namespace NRpcProxy;
using namespace NComponentStateChecker;
using namespace NTransactionClient;
using namespace NYTree;
using namespace NYson;

using NYT::ToProto;

static const TYsonString EmptyMap = TYsonString(TString("{}"));

////////////////////////////////////////////////////////////////////////////////

class TProxyService
    : public TServiceBase
{
public:
    TProxyService(IInvokerPtr proxyInvoker, TQueryTrackerProxyPtr queryTracker, IComponentStateCheckerPtr ComponentStateChecker)
        : TServiceBase(
            std::move(proxyInvoker),
            TQueryTrackerServiceProxy::GetDescriptor(),
            QueryTrackerLogger())
        , QueryTracker_(std::move(queryTracker))
        , ComponentStateChecker_(std::move(ComponentStateChecker))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(StartQuery));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(AbortQuery));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetQueryResult));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ReadQueryResult));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetQuery));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ListQueries));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(AlterQuery));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetQueryTrackerInfo));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetQueryDeclaredParametersInfo));
    }

private:
    const TQueryTrackerProxyPtr QueryTracker_;
    const IComponentStateCheckerPtr ComponentStateChecker_;

    DECLARE_RPC_SERVICE_METHOD(NQueryTrackerClient::NProto, StartQuery)
    {
        YT_VERIFY(NRpcProxy::NProto::TReqStartQuery::GetDescriptor()->field_count() == 11);
        YT_VERIFY(NRpcProxy::NProto::TRspStartQuery::GetDescriptor()->field_count() == 1);

        auto rpcRequest = request->rpc_proxy_request();
        auto* rpcResponse = response->mutable_rpc_proxy_response();

        auto queryId = TQueryId::Create();

        TStartQueryOptions options;
        if (rpcRequest.has_query_tracker_stage()) {
            options.QueryTrackerStage = rpcRequest.query_tracker_stage();
        }
        if (rpcRequest.has_settings()) {
            options.Settings = ConvertToNode(TYsonStringBuf(rpcRequest.settings()));
        }
        if (rpcRequest.has_annotations()) {
            options.Annotations = ConvertToNode(TYsonStringBuf(rpcRequest.annotations()))->AsMap();
        }
        if (rpcRequest.has_access_control_object()) {
            options.AccessControlObject = rpcRequest.access_control_object();
        }
        options.AccessControlObjects = rpcRequest.has_access_control_objects()
            ? std::make_optional(FromProto<std::vector<std::string>>(rpcRequest.access_control_objects().items()))
            : std::nullopt;

        options.Draft = rpcRequest.draft();

        if (rpcRequest.has_mutating_options()) {
            options.MutationId = FromProto<TMutationId>(rpcRequest.mutating_options().mutation_id());
            options.Retry = rpcRequest.mutating_options().retry();
        }

        for (const auto& requestFile : rpcRequest.files()) {
            auto file = New<TQueryFile>();
            file->Name = requestFile.name();
            file->Content = requestFile.content();
            file->Type = FromProto<EContentType>(requestFile.type());
            options.Files.emplace_back(file);
        }

        for (const auto& protoSecret : rpcRequest.secrets()) {
            auto secret = New<TQuerySecret>();
            secret->Id = protoSecret.id();
            secret->Category = protoSecret.category();
            secret->Subcategory = protoSecret.subcategory();
            secret->YPath = protoSecret.ypath();
            options.Secrets.emplace_back(std::move(secret));
        }

        auto engine = ConvertQueryEngineFromProto(rpcRequest.engine());
        auto query = rpcRequest.query();
        auto user = context->GetAuthenticationIdentity().User;

        context->AnnotateRequest();

        // On a retry with the same mutation id, StartQuery returns the id of the already started query.
        queryId = QueryTracker_->StartQuery(queryId, engine, query, options, user);
        ToProto(rpcResponse->mutable_query_id(), queryId);

        context->AnnotateResponse()
            .With("QueryId", queryId);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryTrackerClient::NProto, AbortQuery)
    {
        YT_VERIFY(NRpcProxy::NProto::TReqAbortQuery::GetDescriptor()->field_count() == 3);
        YT_VERIFY(NRpcProxy::NProto::TRspAbortQuery::GetDescriptor()->field_count() == 0);

        auto rpcRequest = request->rpc_proxy_request();

        auto queryId = FromProto<TQueryId>(rpcRequest.query_id());

        TAbortQueryOptions options;
        if (rpcRequest.has_query_tracker_stage()) {
            options.QueryTrackerStage = rpcRequest.query_tracker_stage();
        }
        options.AbortMessage = rpcRequest.has_abort_message()
            ? std::make_optional(rpcRequest.abort_message())
            : std::nullopt;

        auto user = context->GetAuthenticationIdentity().User;

        context->AnnotateRequest()
            .With("QueryId", queryId);

        QueryTracker_->AbortQuery(queryId, options, user);

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryTrackerClient::NProto, GetQueryResult)
    {
        YT_VERIFY(NRpcProxy::NProto::TReqGetQueryResult::GetDescriptor()->field_count() == 4);
        YT_VERIFY(NRpcProxy::NProto::TRspGetQueryResult::GetDescriptor()->field_count() == 7);

        auto rpcRequest = request->rpc_proxy_request();
        auto* rpcResponse = response->mutable_rpc_proxy_response();

        auto queryId = FromProto<TQueryId>(rpcRequest.query_id());

        TGetQueryResultOptions options;
        options.UseRawResult = rpcRequest.use_raw_result();

        auto resultIndex = rpcRequest.result_index();
        auto user = context->GetAuthenticationIdentity().User;

        context->AnnotateRequest()
            .With("QueryId", queryId)
            .With("ResultIndex", resultIndex)
            .With("UseRawResult", options.UseRawResult);

        auto queryResult = QueryTracker_->GetQueryResult(queryId, resultIndex, options, user);

        ToProto(rpcResponse->mutable_query_id(), queryResult.Id);
        rpcResponse->set_result_index(queryResult.ResultIndex);
        if (queryResult.Schema) {
            ToProto(rpcResponse->mutable_schema(), queryResult.Schema);
        }
        ToProto(rpcResponse->mutable_error(), queryResult.Error);
        rpcResponse->set_is_truncated(queryResult.IsTruncated);
        if (queryResult.FullResult) {
            rpcResponse->set_full_result(queryResult.FullResult.AsStringBuf());
        }
        ToProto(rpcResponse->mutable_data_statistics(), queryResult.DataStatistics);

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryTrackerClient::NProto, ReadQueryResult)
    {
        YT_VERIFY(NRpcProxy::NProto::TReqReadQueryResult::GetDescriptor()->field_count() == 7);
        YT_VERIFY(NRpcProxy::NProto::TRspReadQueryResult::GetDescriptor()->field_count() == 1);

        auto rpcRequest = request->rpc_proxy_request();
        auto* rpcResponse = response->mutable_rpc_proxy_response();

        auto queryId = FromProto<TQueryId>(rpcRequest.query_id());

        TReadQueryResultOptions options;
        options.UseRawResult = rpcRequest.use_raw_result();
        if (rpcRequest.has_query_tracker_stage()) {
            options.QueryTrackerStage = rpcRequest.query_tracker_stage();
        }
        options.LowerRowIndex = rpcRequest.has_lower_row_index()
            ? std::make_optional(rpcRequest.lower_row_index())
            : std::nullopt;
        options.UpperRowIndex = rpcRequest.has_upper_row_index()
            ? std::make_optional(rpcRequest.upper_row_index())
            : std::nullopt;
        options.Columns = rpcRequest.has_columns()
            ? std::make_optional(FromProto<std::vector<std::string>>(rpcRequest.columns().items()))
            : std::nullopt;

        auto resultIndex = rpcRequest.result_index();
        auto user = context->GetAuthenticationIdentity().User;

        context->AnnotateRequest()
            .With("QueryId", queryId)
            .With("ResultIndex", resultIndex)
            .With("UseRawResult", options.UseRawResult);

        auto rowset = QueryTracker_->ReadQueryResult(queryId, resultIndex, options, user);

        response->Attachments() = SerializeRowset(
            *rowset->GetSchema(),
            rowset->GetRows(),
            rpcResponse->mutable_rowset_descriptor());

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryTrackerClient::NProto, GetQuery)
    {
        YT_VERIFY(NRpcProxy::NProto::TReqGetQuery::GetDescriptor()->field_count() == 7);
        YT_VERIFY(NRpcProxy::NProto::TRspGetQuery::GetDescriptor()->field_count() == 1);

        auto rpcRequest = request->rpc_proxy_request();
        auto* rpcResponse = response->mutable_rpc_proxy_response();

        auto queryId = FromProto<TQueryId>(rpcRequest.query_id());

        TGetQueryOptions options;
        if (rpcRequest.has_query_tracker_stage()) {
            options.QueryTrackerStage = rpcRequest.query_tracker_stage();
        }
        options.Attributes = rpcRequest.has_attributes()
            ? FromProto<TAttributeFilter>(rpcRequest.attributes())
            : TAttributeFilter();
        options.Timestamp = rpcRequest.has_timestamp()
            ? FromProto<NTransactionClient::TTimestamp>(rpcRequest.timestamp())
            : NullTimestamp;

        options.ProgressOptions = rpcRequest.has_progress_options()
            ? ConvertToNode(TYsonStringBuf(rpcRequest.progress_options()))->AsMap()
            : nullptr;

        auto user = context->GetAuthenticationIdentity().User;

        context->AnnotateRequest()
            .With("QueryId", queryId)
            .With("ProgressOptions", ConvertToYsonString(options.ProgressOptions));

        auto query = QueryTracker_->GetQuery(queryId, options, user);
        ToProto(rpcResponse->mutable_query(), query);

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryTrackerClient::NProto, ListQueries)
    {
        YT_VERIFY(NRpcProxy::NProto::TReqListQueries::GetDescriptor()->field_count() == 15);
        YT_VERIFY(NRpcProxy::NProto::TRspListQueries::GetDescriptor()->field_count() == 3);

        auto rpcRequest = request->rpc_proxy_request();
        auto* rpcResponse = response->mutable_rpc_proxy_response();

        TListQueriesOptions options;
        if (rpcRequest.has_query_tracker_stage()) {
            options.QueryTrackerStage = rpcRequest.query_tracker_stage();
        }
        options.FromTime = rpcRequest.has_from_time()
            ? std::make_optional(TInstant::FromValue(rpcRequest.from_time()))
            : std::nullopt;

        options.ToTime = rpcRequest.has_to_time()
            ? std::make_optional(TInstant::FromValue(rpcRequest.to_time()))
            : std::nullopt;

        options.CursorTime = rpcRequest.has_cursor_time()
            ? std::make_optional(TInstant::FromValue(rpcRequest.cursor_time()))
            : std::nullopt;

        options.CursorDirection = FromProto<EOperationSortDirection>(rpcRequest.cursor_direction());

        options.UserFilter = rpcRequest.has_user_filter()
            ? std::make_optional(rpcRequest.user_filter())
            : std::nullopt;

        options.StateFilter = rpcRequest.has_state_filter()
            ? std::make_optional(ConvertQueryStateFromProto(rpcRequest.state_filter()))
            : std::nullopt;

        options.EngineFilter = rpcRequest.has_engine_filter()
            ? std::make_optional(ConvertQueryEngineFromProto(rpcRequest.engine_filter()))
            : std::nullopt;

        options.SubstrFilter = rpcRequest.has_substr_filter()
            ? std::make_optional(rpcRequest.substr_filter())
            : std::nullopt;

        options.Limit = rpcRequest.limit();

        options.Attributes = rpcRequest.has_attributes()
            ? FromProto<TAttributeFilter>(rpcRequest.attributes())
            : TAttributeFilter();

        options.SearchByTokenPrefix = rpcRequest.search_by_token_prefix();
        options.UseFullTextSearch = rpcRequest.use_full_text_search();
        options.TutorialFilter = rpcRequest.tutorial_filter();
        options.SortOrder = FromProto<EListQueriesSortOrder>(rpcRequest.sort_order());

        auto user = context->GetAuthenticationIdentity().User;

        context->AnnotateRequest();

        auto result = QueryTracker_->ListQueries(options, user);

        for (const auto& query : result.Queries) {
            ToProto(rpcResponse->add_queries(), query);
        }
        rpcResponse->set_incomplete(result.Incomplete);
        rpcResponse->set_timestamp(ToProto(result.Timestamp));

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryTrackerClient::NProto, AlterQuery)
    {
        YT_VERIFY(NRpcProxy::NProto::TReqAlterQuery::GetDescriptor()->field_count() == 5);
        YT_VERIFY(NRpcProxy::NProto::TRspAlterQuery::GetDescriptor()->field_count() == 0);

        auto rpcRequest = request->rpc_proxy_request();
        auto queryId = FromProto<TQueryId>(rpcRequest.query_id());

        TAlterQueryOptions options;
        if (rpcRequest.has_query_tracker_stage()) {
            options.QueryTrackerStage = rpcRequest.query_tracker_stage();
        }
        options.Annotations = rpcRequest.has_annotations()
            ? ConvertToNode(TYsonStringBuf(rpcRequest.annotations()))->AsMap()
            : nullptr;

        options.AccessControlObject = rpcRequest.has_access_control_object()
            ? std::make_optional(rpcRequest.access_control_object())
            : std::nullopt;

        options.AccessControlObjects = rpcRequest.has_access_control_objects()
            ? std::make_optional(FromProto<std::vector<std::string>>(rpcRequest.access_control_objects().items()))
            : std::nullopt;

        auto user = context->GetAuthenticationIdentity().User;

        context->AnnotateRequest()
            .With("QueryId", queryId);

        QueryTracker_->AlterQuery(queryId, options, user);

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryTrackerClient::NProto, GetQueryTrackerInfo)
    {
        YT_VERIFY(NRpcProxy::NProto::TReqGetQueryTrackerInfo::GetDescriptor()->field_count() == 3);
        YT_VERIFY(NRpcProxy::NProto::TRspGetQueryTrackerInfo::GetDescriptor()->field_count() == 7);

        auto rpcRequest = request->rpc_proxy_request();
        auto* rpcResponse = response->mutable_rpc_proxy_response();

        TGetQueryTrackerInfoOptions options;
        if (rpcRequest.has_query_tracker_stage()) {
            options.QueryTrackerStage = rpcRequest.query_tracker_stage();
        }
        if (rpcRequest.has_attributes()) {
            options.Attributes = FromProto<TAttributeFilter>(rpcRequest.attributes());
        }
        if (rpcRequest.has_settings()) {
            options.Settings = ConvertToNode(TYsonStringBuf(rpcRequest.settings()));
        }
        context->AnnotateRequest();

        auto result = QueryTracker_->GetQueryTrackerInfo(options);

        rpcResponse->set_query_tracker_stage(result.QueryTrackerStage);
        rpcResponse->set_cluster_name(result.ClusterName);
        rpcResponse->set_supported_features(ToProto(result.SupportedFeatures));
        for (const auto& accessControlObject : result.AccessControlObjects) {
            *rpcResponse->add_access_control_objects() = accessControlObject;
        }
        for (const auto& cluster : result.Clusters) {
            *rpcResponse->add_clusters() = cluster;
        }
        rpcResponse->set_engines_info(ToProto(result.EnginesInfo.value_or(TYsonString(TString("{}")))));
        if (result.ExpectedTablesVersion) {
            rpcResponse->set_expected_tables_version(result.ExpectedTablesVersion.value());
        }

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryTrackerClient::NProto, GetQueryDeclaredParametersInfo)
    {
        YT_VERIFY(NRpcProxy::NProto::TReqGetQueryDeclaredParametersInfo::GetDescriptor()->field_count() == 4);
        YT_VERIFY(NRpcProxy::NProto::TRspGetQueryDeclaredParametersInfo::GetDescriptor()->field_count() == 1);

        auto rpcRequest = request->rpc_proxy_request();
        auto* rpcResponse = response->mutable_rpc_proxy_response();

        TGetQueryDeclaredParametersInfoOptions options;
        if (rpcRequest.has_query_tracker_stage()) {
            options.QueryTrackerStage = rpcRequest.query_tracker_stage();
        }
        if (rpcRequest.has_settings()) {
            options.Settings = TYsonString(rpcRequest.settings());
        }
        options.Query = rpcRequest.query();
        options.Engine = ConvertQueryEngineFromProto(rpcRequest.engine());
        context->AnnotateRequest();

        auto result = QueryTracker_->GetQueryDeclaredParametersInfo(options);

        rpcResponse->set_declared_parameters_info(ToProto(result.Parameters));

        context->Reply();
    }

    bool IsUp(const TCtxDiscoverPtr& /*context*/) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return !ComponentStateChecker_->IsComponentBanned();
    }
};

////////////////////////////////////////////////////////////////////////////////

IServicePtr CreateProxyService(IInvokerPtr proxyInvoker, TQueryTrackerProxyPtr queryTracker, IComponentStateCheckerPtr ComponentStateChecker)
{
    return New<TProxyService>(std::move(proxyInvoker), std::move(queryTracker), std::move(ComponentStateChecker));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryTracker
