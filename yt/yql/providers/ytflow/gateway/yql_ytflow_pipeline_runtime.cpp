#include "yql_ytflow_pipeline_runtime.h"

#include "yql_ytflow_utils.h"

#include <yql/essentials/utils/log/log.h>

#include <yt/yt/client/api/client.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/node.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>

#include <vector>

namespace NYql::NYtflow::NPrivate {

namespace {

using namespace NYT;
using namespace NYT::NApi;
using namespace NYT::NScheduler;
using namespace NYT::NYTree;

constexpr TStringBuf LegacyOperationIdAttribute = "_yql_ytflow_vanilla_operation_id";

TFuture<TPreviousPipelineRun> FindLiveOperations(
    TPreviousPipelineRun run,
    TString runtimeCluster,
    std::optional<TString> recordedId,
    const TYtflowSettings::TConstPtr& config,
    const TConfigClusters::TPtr& configClusters,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    YQL_CLOG(INFO, ProviderYtflow) << "Fetching previous operations...";

    TFuture<TOperation> futureRecordedOperation;
    std::optional<TOperationId> recordedOperationId;
    if (recordedId) {
        recordedOperationId.emplace(TGuid::FromString(*recordedId));
        TGetOperationOptions options;
        options.Attributes = {"id", "state"};
        options.Timeout = rpcTimeout;
        futureRecordedOperation = run.RuntimeClient->GetOperation(*recordedOperationId, options);
    }

    TListOperationsOptions options;
    options.IncludeArchive = false;
    options.IncludeCounters = false;
    options.SubstrFilter = "yql_pipeline_path";
    options.TypeFilter = EOperationType::Vanilla;
    options.Attributes = {"id", "provided_spec", "state"};
    options.Timeout = rpcTimeout;
    auto futureListedOperations = run.RuntimeClient->ListOperations(options);

    std::vector<TFuture<void>> futures{futureListedOperations.AsVoid()};
    if (futureRecordedOperation) {
        futures.push_back(futureRecordedOperation.AsVoid());
    }
    return AllSet(std::move(futures)).Apply(BIND([
        futureRecordedOperation,
        futureListedOperations,
        recordedOperationId,
        config = config,
        configClusters = configClusters,
        logCtx = NYql::NLog::CurrentLogContextPath(),
        runtimeCluster = std::move(runtimeCluster),
        run = std::move(run)
    ] (const std::vector<TError>&) mutable {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

        THashSet<TOperationId> liveIds;
        THashSet<TOperationId> finishedIds;
        auto observeOperation = [&] (const TOperation& operation) {
            if (!operation.Id || !operation.State) {
                THROW_ERROR_EXCEPTION("Missing id or state of previous pipeline operation");
            }
            switch (*operation.State) {
                case EOperationState::Aborted:
                case EOperationState::Failed:
                case EOperationState::Completed:
                    finishedIds.insert(*operation.Id);
                    return;
                default:
                    break;
            }
            if (liveIds.insert(*operation.Id).second) {
                run.OperationIds.push_back(*operation.Id);
            }
        };
        if (futureRecordedOperation) {
            const auto& operationOrError = futureRecordedOperation.GetOrCrash();
            if (operationOrError.IsOK()) {
                const auto& operation = operationOrError.Value();
                observeOperation(operation);
            } else if (!operationOrError.FindMatching(NScheduler::EErrorCode::NoSuchOperation)) {
                operationOrError
                    .ThrowOnError();
            }
        }

        const auto& result = futureListedOperations.GetOrCrash()
            .ValueOrThrow();
        if (result.Incomplete) {
            THROW_ERROR_EXCEPTION("Cannot identify previous pipeline operations: scheduler returned an incomplete list")
                .With("pipeline_cluster", ResolvePipelineClusterName(*config, *configClusters))
                .With("pipeline_path", GetCanonicalPipelinePath(*config));
        }
        for (const auto& operation : result.Operations) {
            if (!operation.Id) {
                THROW_ERROR_EXCEPTION("Missing id of listed pipeline operation");
            }
            if (recordedOperationId == *operation.Id) {
                observeOperation(operation);
                continue;
            }
            auto spec = ConvertTo<IMapNodePtr>(operation.ProvidedSpec);
            auto description = spec->FindChildValue<IMapNodePtr>("description");
            if (!description) {
                THROW_ERROR_EXCEPTION("Missing description of listed pipeline operation")
                    .With("operation_id", *operation.Id);
            }
            if (DoesOperationDescriptionMatchPipeline(*description, *config, *configClusters)) {
                observeOperation(operation);
            }
        }

        // The two scheduler calls can observe the same operation before and after it finishes.
        EraseIf(run.OperationIds, [&] (const TOperationId& id) { return finishedIds.contains(id); });
        if (!run.OperationIds.empty()) {
            YQL_CLOG(INFO, ProviderYtflow)
                .With("PipelinePath", GetCanonicalPipelinePath(*config))
                .With("RuntimeCluster", runtimeCluster)
                .With("OperationIds", NYT::Format("%v", run.OperationIds))
                << "Found unfinished operations from the previous pipeline run";
        } else if (!finishedIds.empty()) {
            YQL_CLOG(INFO, ProviderYtflow) << "Found no alive previous operations";
        }
        return std::move(run);
    }).AsyncVia(invoker));
}

} // namespace

NYT::TFuture<TPreviousPipelineRun> FindPreviousYqlPipelineRun(
    const NYT::NApi::IClientPtr& client,
    const TYtflowSettings::TConstPtr& config,
    const TConfigClusters::TPtr& configClusters,
    const NYT::TCallback<NYT::NApi::IClientPtr(const TString&)>& getRuntimeClient,
    TDuration rpcTimeout,
    const NYT::IInvokerPtr& invoker)
{
    YQL_CLOG(INFO, ProviderYtflow) << "Getting previous operation info...";

    TGetNodeOptions options;
    options.Attributes = TAttributeFilter{TString(LegacyOperationIdAttribute), TString(VanillaInfoAttribute)};
    options.Timeout = rpcTimeout;
    return client->GetNode(GetCanonicalPipelinePath(*config), options)
        .Apply(BIND([
            client = client,
            config = config,
            configClusters = configClusters,
            getRuntimeClient = getRuntimeClient,
            invoker = invoker,
            logCtx = NYql::NLog::CurrentLogContextPath(),
            rpcTimeout
        ] (const NYT::NYson::TYsonString& serializedNode) {
            YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

            auto node = ConvertTo<INodePtr>(serializedNode);
            std::optional<TString> operationId;
            TString runtimeCluster;
            TPreviousPipelineRun run;
            if (auto id = node->Attributes().Find<TString>(LegacyOperationIdAttribute)) {
                run.RuntimeClient = client;
                runtimeCluster = config->Cluster.Get().GetOrElse("");
                operationId = *id;
                run.MetadataAttribute = TString(LegacyOperationIdAttribute);
            } else if (auto info = node->Attributes().Find<IMapNodePtr>(VanillaInfoAttribute)) {
                if (auto cluster = info->FindChildValue<TString>("runtime_cluster")) {
                    run.RuntimeClient = getRuntimeClient(*cluster);
                    runtimeCluster = *cluster;
                    if (!run.RuntimeClient) {
                        THROW_ERROR_EXCEPTION("Cannot access the recorded pipeline runtime cluster")
                            .With("pipeline_path", GetCanonicalPipelinePath(*config))
                            .With("runtime_cluster", *cluster);
                    }
                }
                operationId = info->FindChildValue<TString>("operation_id");
                run.MetadataAttribute = TString(VanillaInfoAttribute);
            }
            if (!run.RuntimeClient) {
                return MakeFuture(std::move(run));
            }

            return FindLiveOperations(
                std::move(run),
                std::move(runtimeCluster),
                std::move(operationId),
                config,
                configClusters,
                rpcTimeout,
                invoker);
        }).AsyncVia(invoker));
}

} // namespace NYql::NYtflow::NPrivate
