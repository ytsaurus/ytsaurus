#include "yql_ytflow_pipeline_ownership.h"

#include <yt/yql/providers/ytflow/provider/yql_ytflow_constants.h>

#include <yt/yt/flow/library/cpp/client/public.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/ypath/token.h>

#include <yt/yt/core/ytree/attributes.h>
#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/helpers.h>

#include <optional>

namespace NYql::NYtflow::NPrivate {

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NYT;
using namespace NYT::NApi;
using namespace NYT::NCypressClient;
using namespace NYT::NObjectClient;
using namespace NYT::NYPath;
using namespace NYT::NYTree;

////////////////////////////////////////////////////////////////////////////////

struct TPipelineNodeInfo
{
    TNodeId NodeId;
    std::optional<i64> FormatVersion;
    std::optional<EObjectType> YqlNodeType;
};

template <class TValue>
TFuture<std::optional<TValue>> TryGetNode(
    IClientBase* client,
    const TYPath& path,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    TGetNodeOptions options;
    options.Timeout = rpcTimeout;
    return client->GetNode(path, options)
        .Apply(BIND([] (const TErrorOr<NYson::TYsonString>& nodeYsonOrError) -> std::optional<TValue> {
            if (!nodeYsonOrError.IsOK() && nodeYsonOrError.FindMatching(NYTree::EErrorCode::ResolveError)) {
                return std::nullopt;
            }
            const auto& nodeYson = nodeYsonOrError
                .ValueOrThrow();
            return ConvertTo<TValue>(nodeYson);
        }).AsyncVia(invoker));
}

TFuture<void> ValidatePipelinePath(
    const ITransactionPtr& transaction,
    TNodeId nodeId,
    const TYPath& path,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    TGetNodeOptions options;
    options.Timeout = rpcTimeout;

    // Address the locked object by id: a Cypress link in the original path can
    // be redirected independently of the lock on its target.
    return transaction->GetNode(Format("#%v/@path", nodeId), options)
        .Apply(BIND([path = path, nodeId] (const NYson::TYsonString& pathYson) {
            auto actualPath = ConvertTo<TYPath>(pathYson);
            auto escapedPath = TryEscapeNonAsciiYPathLiterals(path)
                .ValueOrThrow();
            if (actualPath != escapedPath) {
                THROW_ERROR_EXCEPTION("Pipeline path must not contain Cypress links")
                    .With("pipeline_path", path)
                    .With("actual_pipeline_path", actualPath)
                    .With("pipeline_node_id", nodeId);
            }
        }).AsyncVia(invoker));
}

TFuture<TNodeId> FinishPipelineRootCreation(
    const ITransactionPtr& transaction,
    const TYPath& path,
    TNodeId nodeId,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    return BIND(&ValidatePipelinePath, transaction, nodeId, path, rpcTimeout, invoker)
        .AsyncVia(invoker)
        .Run()
        .Apply(BIND([transaction = transaction, path = path, rpcTimeout] {
            TCreateNodeOptions options;
            options.Timeout = rpcTimeout;
            return transaction->CreateNode(
                Format("%v/%v", path, YTFLOW_SUBDIRECTORY),
                EObjectType::MapNode,
                options);
        }).AsyncVia(invoker))
        .Apply(BIND([transaction = transaction] (TNodeId) {
            return transaction->Commit();
        }).AsyncVia(invoker))
        .Apply(BIND([transaction = transaction, nodeId] (const TTransactionCommitResult&) {
            // Keep the bootstrap transaction alive until commit completes.
            return nodeId;
        }).AsyncVia(invoker));
}

TFuture<TNodeId> CreatePipelineRoot(
    const IClientPtr& client,
    const ITransactionPtr& transaction,
    const TYPath& path,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    return BIND([transaction = transaction, path = path, rpcTimeout] {
        TCreateNodeOptions options;
        options.Timeout = rpcTimeout;
        options.Recursive = true;
        options.Attributes = CreateEphemeralAttributes();
        options.Attributes->Set(
            NFlow::PipelineFormatVersionAttribute,
            NFlow::CurrentPipelineFormatVersion);
        return transaction->CreateNode(path, EObjectType::MapNode, options);
    }).AsyncVia(invoker).Run()
        .Apply(BIND([
            client = client,
            transaction = transaction,
            path = path,
            rpcTimeout,
            invoker = invoker
        ] (const TErrorOr<TNodeId>& rootOrError) {
            bool rootAlreadyExists = !rootOrError.IsOK() && rootOrError.FindMatching(NYTree::EErrorCode::AlreadyExists);
            auto futureRootInitialization = rootOrError.IsOK()
                ? FinishPipelineRootCreation(transaction, path, rootOrError.Value(), rpcTimeout, invoker)
                : MakeFuture<TNodeId>(rootOrError);

            return futureRootInitialization.Apply(BIND([=] (const TErrorOr<TNodeId>& rootIdOrError) {
                if (rootIdOrError.IsOK()) {
                    return MakeFuture<TNodeId>(rootIdOrError);
                }

                return BIND([transaction] {
                    return transaction->Abort();
                }).AsyncVia(invoker).Run()
                    .Apply(BIND([
                        client,
                        transaction,
                        path,
                        rpcTimeout,
                        invoker,
                        rootAlreadyExists,
                        error = TError(rootIdOrError)
                    ] (const TError&) {
                        // Retain the transaction through abort; its error must not mask the original failure.
                        if (!rootAlreadyExists) {
                            return MakeFuture<TNodeId>(error);
                        }

                        TGetNodeOptions options;
                        options.Timeout = rpcTimeout;
                        return client->GetNode(path + "/@id", options)
                            .Apply(BIND([] (const NYson::TYsonString& idYson) {
                                return ConvertTo<TNodeId>(idYson);
                            }).AsyncVia(invoker));
                    }).AsyncVia(invoker));
            }).AsyncVia(invoker));
        }).AsyncVia(invoker));
}

TFuture<TNodeId> MaterializePipelineRoot(
    const IClientPtr& client,
    const TYPath& path,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    TGetNodeOptions options;
    options.Timeout = rpcTimeout;
    return client->GetNode(path + "/@id", options)
        .Apply(BIND([=, client = client, path = path, invoker = invoker] (const TErrorOr<NYson::TYsonString>& rootYsonOrError) {
            if (rootYsonOrError.IsOK() || !rootYsonOrError.FindMatching(NYTree::EErrorCode::ResolveError)) {
                const auto& rootYson = rootYsonOrError
                    .ValueOrThrow();
                return MakeFuture(ConvertTo<TNodeId>(rootYson));
            }

            TTransactionStartOptions options;
            options.Timeout = rpcTimeout;
            return client->StartTransaction(NTransactionClient::ETransactionType::Master, options)
                .Apply(BIND([=] (const ITransactionPtr& transaction) {
                    return CreatePipelineRoot(client, transaction, path, rpcTimeout, invoker);
                }).AsyncVia(invoker));
        }).AsyncVia(invoker));
}

TFuture<TNodeId> LockPipelineRoot(
    const ITransactionPtr& transaction,
    const TYPath& path,
    TNodeId expectedId,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    TLockNodeOptions options;
    options.Timeout = rpcTimeout;
    options.ChildKey = YTFLOW_SUBDIRECTORY;
    return transaction->LockNode(path, ELockMode::Shared, options)
        .Apply(BIND([=, transaction = transaction, path = path, invoker = invoker] (const TLockNodeResult& rootLock) {
            if (rootLock.NodeId != expectedId) {
                THROW_ERROR_EXCEPTION("Pipeline was replaced while acquiring the deployment lock")
                    .With("pipeline_path", path)
                    .With("expected_node_id", expectedId)
                    .With("actual_node_id", rootLock.NodeId);
            }

            return ValidatePipelinePath(transaction, rootLock.NodeId, path, rpcTimeout, invoker)
                .Apply(BIND([nodeId = rootLock.NodeId] {
                    return nodeId;
                }).AsyncVia(invoker));
        }).AsyncVia(invoker));
}

TFuture<TPipelineNodeInfo> InspectPipelineNode(
    const ITransactionPtr& transaction,
    const TYPath& path,
    TNodeId nodeId,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    return TryGetNode<i64>(
        transaction.Get(),
        Format("%v/@%v", path, NFlow::PipelineFormatVersionAttribute),
        rpcTimeout,
        invoker)
        .Apply(BIND([=, transaction = transaction, path = path, invoker = invoker] (std::optional<i64> formatVersion) {
            // The root child-key lock protects the marker entry, not a link's target.
            return TryGetNode<EObjectType>(
                transaction.Get(),
                Format("%v/%v&/@type", path, YTFLOW_SUBDIRECTORY),
                rpcTimeout,
                invoker)
                .Apply(BIND([nodeId, formatVersion] (std::optional<EObjectType> yqlNodeType) {
                    return TPipelineNodeInfo{
                        .NodeId = nodeId,
                        .FormatVersion = formatVersion,
                        .YqlNodeType = yqlNodeType,
                    };
                }).AsyncVia(invoker));
        }).AsyncVia(invoker));
}

void ValidateYqlDeployment(const TPipelineNodeInfo& info, const TYPath& path)
{
    constexpr i64 MinSupportedPipelineFormatVersion = 1;

    if (!info.YqlNodeType) {
        THROW_ERROR_EXCEPTION("Cannot deploy: no YQL pipeline marker")
            .With("pipeline_path", path)
            .With("pipeline_node_id", info.NodeId)
            .With("pipeline_format_version", info.FormatVersion);
    }
    if (*info.YqlNodeType != EObjectType::MapNode) {
        THROW_ERROR_EXCEPTION("Cannot deploy: YQL pipeline marker must be a map node")
            .With("pipeline_path", path)
            .With("pipeline_node_id", info.NodeId)
            .With("yql_node_type", *info.YqlNodeType);
    }
    if (info.FormatVersion &&
        (*info.FormatVersion < MinSupportedPipelineFormatVersion || *info.FormatVersion > NFlow::CurrentPipelineFormatVersion))
    {
        THROW_ERROR_EXCEPTION("Cannot deploy: unsupported YQL pipeline format version")
            .With("pipeline_path", path)
            .With("pipeline_node_id", info.NodeId)
            .With("pipeline_format_version", *info.FormatVersion)
            .With("min_supported_pipeline_format_version", MinSupportedPipelineFormatVersion)
            .With("supported_pipeline_format_version", NFlow::CurrentPipelineFormatVersion);
    }
}

TFuture<void> LockLegacyMaster(
    const IClientPtr& client,
    const ITransactionPtr& transaction,
    const TYPath& path,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    auto masterLockPath = Format("%v/%v/master_lock", path, YTFLOW_SUBDIRECTORY);
    TCreateNodeOptions options;
    options.Timeout = rpcTimeout;
    options.IgnoreExisting = true;
    return client->CreateNode(masterLockPath, EObjectType::Document, options)
        .Apply(BIND([=, transaction = transaction] (TNodeId) {
            // Retain mutual exclusion with gateway versions that only lock master_lock.
            TLockNodeOptions options;
            options.Timeout = rpcTimeout;
            return transaction->LockNode(masterLockPath, ELockMode::Exclusive, options).AsVoid();
        }).AsyncVia(invoker));
}

TFuture<void> InitializePipelineFormatVersion(
    const IClientPtr& client,
    const TYPath& path,
    const TPipelineNodeInfo& pipelineInfo,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    if (pipelineInfo.FormatVersion) {
        return OKFuture;
    }

    auto formatVersionPath = Format("%v/@%v", path, NFlow::PipelineFormatVersionAttribute);
    return TryGetNode<i64>(client.Get(), formatVersionPath, rpcTimeout, invoker)
        .Apply(BIND([=, client = client, path = path] (std::optional<i64> formatVersion) {
            auto currentInfo = pipelineInfo;
            currentInfo.FormatVersion = formatVersion;
            ValidateYqlDeployment(currentInfo, path);

            if (formatVersion) {
                return OKFuture;
            }

            TSetNodeOptions options;
            options.Timeout = rpcTimeout;
            return client->SetNode(
                formatVersionPath,
                NYson::ConvertToYsonString(NFlow::CurrentPipelineFormatVersion),
                options);
        }).AsyncVia(invoker));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

NYT::TFuture<void> AcquireYqlPipelineMasterLock(
    const NYT::NApi::IClientPtr& client,
    const NYT::NApi::ITransactionPtr& transaction,
    const NYT::NYPath::TYPath& pipelinePath,
    TDuration rpcTimeout,
    const NYT::IInvokerPtr& invoker)
{
    return BIND(&MaterializePipelineRoot, client, pipelinePath, rpcTimeout, invoker)
        .AsyncVia(invoker)
        .Run()
        .Apply(BIND([
            transaction = transaction,
            pipelinePath = pipelinePath,
            rpcTimeout,
            invoker = invoker
        ] (TNodeId expectedId) {
            return LockPipelineRoot(transaction, pipelinePath, expectedId, rpcTimeout, invoker);
        }).AsyncVia(invoker))
        .Apply(BIND([
            transaction = transaction,
            pipelinePath = pipelinePath,
            rpcTimeout,
            invoker = invoker
        ] (TNodeId nodeId) {
            return InspectPipelineNode(transaction, pipelinePath, nodeId, rpcTimeout, invoker);
        }).AsyncVia(invoker))
        .Apply(BIND([
            client = client,
            transaction = transaction,
            pipelinePath = pipelinePath,
            rpcTimeout,
            invoker = invoker
        ] (const TPipelineNodeInfo& pipelineInfo) {
            ValidateYqlDeployment(pipelineInfo, pipelinePath);
            return LockLegacyMaster(client, transaction, pipelinePath, rpcTimeout, invoker)
                .Apply(BIND(&InitializePipelineFormatVersion, client, pipelinePath, pipelineInfo, rpcTimeout, invoker)
                    .AsyncVia(invoker));
        }).AsyncVia(invoker))
        .Apply(BIND([client = client, transaction = transaction] {
            // Keep both handles alive until the final metadata update completes.
        }).AsyncVia(invoker));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYql::NYtflow::NPrivate
