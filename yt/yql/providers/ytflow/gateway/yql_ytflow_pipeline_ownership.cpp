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

struct TPipelineRoot
{
    TNodeId NodeId;
    bool CreatedByThisDeployment = false;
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

    // A Cypress link in the requested path may be redirected after resolution.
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

TFuture<TPipelineRoot> CreatePipelineRoot(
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
        options.Attributes = MakeYqlPipelineRootAttributes();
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
                    return MakeFuture(TPipelineRoot{
                        .NodeId = rootIdOrError.Value(),
                        .CreatedByThisDeployment = true,
                    });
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
                            return MakeFuture<TPipelineRoot>(error);
                        }

                        TGetNodeOptions options;
                        options.Timeout = rpcTimeout;
                        return client->GetNode(path + "/@id", options)
                            .Apply(BIND([] (const NYson::TYsonString& idYson) {
                                return TPipelineRoot{.NodeId = ConvertTo<TNodeId>(idYson)};
                            }).AsyncVia(invoker));
                    }).AsyncVia(invoker));
            }).AsyncVia(invoker));
        }).AsyncVia(invoker));
}

TFuture<void> LockPipelineRoot(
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
        .Apply(BIND([path = path, expectedId] (const TLockNodeResult& rootLock) {
            if (rootLock.NodeId != expectedId) {
                THROW_ERROR_EXCEPTION("Pipeline was replaced while acquiring the deployment lock")
                    .With("pipeline_path", path)
                    .With("expected_node_id", expectedId)
                    .With("actual_node_id", rootLock.NodeId);
            }
        }).AsyncVia(invoker));
}

void ValidateFormatVersion(std::optional<i64> formatVersion, TNodeId nodeId, const TYPath& path)
{
    constexpr i64 MinSupportedPipelineFormatVersion = 1;

    if (formatVersion &&
        (*formatVersion < MinSupportedPipelineFormatVersion || *formatVersion > NFlow::CurrentPipelineFormatVersion))
    {
        THROW_ERROR_EXCEPTION("Cannot deploy: unsupported YQL pipeline format version")
            .With("pipeline_path", path)
            .With("pipeline_node_id", nodeId)
            .With("pipeline_format_version", *formatVersion)
            .With("min_supported_pipeline_format_version", MinSupportedPipelineFormatVersion)
            .With("supported_pipeline_format_version", NFlow::CurrentPipelineFormatVersion);
    }
}

TYqlPipelineRootInfo ValidatePipelineAttributes(
    const TYPath& path,
    TNodeId nodeId,
    std::optional<i64> formatVersion,
    std::optional<EObjectType> yqlNodeType)
{
    if (!yqlNodeType) {
        THROW_ERROR_EXCEPTION("Cannot deploy: no YQL pipeline marker")
            .With("pipeline_path", path)
            .With("pipeline_node_id", nodeId)
            .With("pipeline_format_version", formatVersion);
    }
    if (*yqlNodeType != EObjectType::MapNode) {
        THROW_ERROR_EXCEPTION("Cannot deploy: YQL pipeline marker must be a map node")
            .With("pipeline_path", path)
            .With("pipeline_node_id", nodeId)
            .With("yql_node_type", *yqlNodeType);
    }
    ValidateFormatVersion(formatVersion, nodeId, path);
    return {.FormatVersion = formatVersion};
}

TFuture<bool> CheckExistenceAndLockDeployment(
    const IClientPtr& client,
    const ITransactionPtr& transaction,
    const TYPath& path,
    const TYqlPipelineRootInfo& info,
    bool createdByThisDeployment,
    EPipelineCreateMode mode,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    const bool pipelineExists = info.IsExistingYqlPipeline();
    auto masterLockPath = Format("%v/%v/master_lock", path, YTFLOW_SUBDIRECTORY);
    TCreateNodeOptions options;
    options.Timeout = rpcTimeout;
    if (pipelineExists &&
        (mode == EPipelineCreateMode::FailIfExists || mode == EPipelineCreateMode::SkipIfExists))
    {
        if (!createdByThisDeployment) {
            return MakeFuture(true);
        }
        // Another deployment can run between bootstrap commit and the root lock. Creating
        // master_lock in the deployment transaction claims it for the first deployment.
        return transaction->CreateNode(masterLockPath, EObjectType::Document, options)
            .Apply(BIND([] (const TErrorOr<TNodeId>& created) {
                if (created.FindMatching(NYTree::EErrorCode::AlreadyExists)) {
                    return true;
                }
                created.ThrowOnError();
                return false;
            }).AsyncVia(invoker));
    }

    options.IgnoreExisting = true;
    return client->CreateNode(masterLockPath, EObjectType::Document, options)
        .Apply(BIND([=, transaction = transaction] (TNodeId) {
            // Retain mutual exclusion with gateway versions that only lock master_lock.
            TLockNodeOptions options;
            options.Timeout = rpcTimeout;
            return transaction->LockNode(masterLockPath, ELockMode::Exclusive, options);
        }).AsyncVia(invoker))
        .Apply(BIND([createdByThisDeployment, pipelineExists] (const TLockNodeResult&) {
            return !createdByThisDeployment && pipelineExists;
        }));
}

TFuture<std::optional<TPipelineRoot>> FindOrCreatePipelineRoot(
    const IClientPtr& client,
    const TYPath& path,
    bool createIfMissing,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    return TryGetNode<TNodeId>(client.Get(), path + "/@id", rpcTimeout, invoker)
        .Apply(BIND([=, client = client, path = path, invoker = invoker] (std::optional<TNodeId> id) {
            if (id) {
                return MakeFuture(std::optional(TPipelineRoot{.NodeId = *id}));
            }
            if (!createIfMissing) {
                return MakeFuture(std::optional<TPipelineRoot>{});
            }
            TTransactionStartOptions options;
            options.Timeout = rpcTimeout;
            return client->StartTransaction(NTransactionClient::ETransactionType::Master, options)
                .Apply(BIND([=] (const ITransactionPtr& transaction) {
                    return CreatePipelineRoot(client, transaction, path, rpcTimeout, invoker);
                }).AsyncVia(invoker))
                .As<std::optional<TPipelineRoot>>();
        }).AsyncVia(invoker));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

NYT::NYTree::IAttributeDictionaryPtr MakeYqlPipelineRootAttributes()
{
    auto attributes = CreateEphemeralAttributes();
    attributes->Set(
        NFlow::PipelineFormatVersionAttribute,
        NFlow::CurrentPipelineFormatVersion);
    return attributes;
}

bool TYqlPipelineRootInfo::IsExistingYqlPipeline() const
{
    return true;
}

NYT::TFuture<TYqlPipelineRootInfo> ValidateYqlPipelineRoot(
    const ITransactionPtr& transaction,
    TNodeId nodeId,
    const TYPath& pipelinePath,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    return BIND(&ValidatePipelinePath, transaction, nodeId, pipelinePath, rpcTimeout, invoker)
        .AsyncVia(invoker)
        .Run()
        .Apply(BIND([=, transaction = transaction, invoker = invoker] {
            return TryGetNode<i64>(
                transaction.Get(),
                Format("#%v/@%v", nodeId, NFlow::PipelineFormatVersionAttribute),
                rpcTimeout,
                invoker);
        }).AsyncVia(invoker))
        .Apply(BIND([
            transaction = transaction,
            nodeId,
            pipelinePath = pipelinePath,
            rpcTimeout,
            invoker = invoker
        ] (std::optional<i64> formatVersion) {
            // Inspect the marker itself to reject links.
            return TryGetNode<EObjectType>(
                transaction.Get(),
                Format("#%v/%v&/@type", nodeId, YTFLOW_SUBDIRECTORY),
                rpcTimeout,
                invoker)
                .Apply(BIND([transaction, pipelinePath, nodeId, formatVersion] (std::optional<EObjectType> yqlNodeType) {
                    // Keep the transaction alive until the marker read completes.
                    return ValidatePipelineAttributes(pipelinePath, nodeId, formatVersion, yqlNodeType);
                }).AsyncVia(invoker));
        }).AsyncVia(invoker));
}

NYT::TFuture<std::optional<TLockedYqlPipelineRoot>> AcquireYqlPipelineMasterLock(
    const IClientPtr& client,
    const ITransactionPtr& transaction,
    const TYPath& pipelinePath,
    EPipelineCreateMode mode,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    bool createIfMissing = mode != EPipelineCreateMode::UpdateOnly;
    return BIND(&FindOrCreatePipelineRoot, client, pipelinePath, createIfMissing, rpcTimeout, invoker)
        .AsyncVia(invoker)
        .Run()
        .Apply(BIND([
            client = client,
            transaction = transaction,
            pipelinePath = pipelinePath,
            mode,
            rpcTimeout,
            invoker = invoker
        ] (const std::optional<TPipelineRoot>& root) {
            if (!root) {
                return MakeFuture(std::optional<TLockedYqlPipelineRoot>{});
            }
            return LockPipelineRoot(transaction, pipelinePath, root->NodeId, rpcTimeout, invoker)
                .Apply(BIND([=] {
                    return ValidateYqlPipelineRoot(transaction, root->NodeId, pipelinePath, rpcTimeout, invoker);
                }).AsyncVia(invoker))
                .Apply(BIND([=] (const TYqlPipelineRootInfo& info) {
                    return CheckExistenceAndLockDeployment(
                        client,
                        transaction,
                        pipelinePath,
                        info,
                        root->CreatedByThisDeployment,
                        mode,
                        rpcTimeout,
                        invoker)
                        .Apply(BIND([client, transaction, nodeId = root->NodeId, info] (bool existedBeforeDeployment) {
                            // Retain both handles until acquisition completes.
                            return std::optional(TLockedYqlPipelineRoot{
                                .NodeId = nodeId,
                                .FormatVersion = info.FormatVersion,
                                .ExistedBeforeDeployment = existedBeforeDeployment,
                            });
                        }).AsyncVia(invoker));
                }).AsyncVia(invoker));
        }).AsyncVia(invoker));
}

bool DidYqlPipelineExistBeforeDeployment(const std::optional<TLockedYqlPipelineRoot>& root)
{
    return root && root->ExistedBeforeDeployment;
}

NYT::TErrorOr<bool> ShouldDeployPipeline(
    EPipelineCreateMode mode,
    bool pipelineExists,
    const TString& pipelinePath)
{
    switch (mode) {
        case EPipelineCreateMode::FailIfExists:
            if (pipelineExists) {
                return NYT::TError("YQL pipeline already exists").With("pipeline_path", pipelinePath);
            }
            return true;
        case EPipelineCreateMode::SkipIfExists:
            return !pipelineExists;
        case EPipelineCreateMode::UpdateOnly:
            if (!pipelineExists) {
                return NYT::TError("YQL pipeline does not exist").With("pipeline_path", pipelinePath);
            }
            return true;
        case EPipelineCreateMode::Replace:
            return true;
    }
    Y_UNREACHABLE();
}

NYT::TFuture<void> InitializeYqlPipelineFormatVersion(
    const IClientPtr& client,
    const TYPath& path,
    const TLockedYqlPipelineRoot& root,
    TDuration rpcTimeout,
    const IInvokerPtr& invoker)
{
    if (root.FormatVersion) {
        return OKFuture;
    }

    auto formatVersionPath = Format("%v/@%v", path, NFlow::PipelineFormatVersionAttribute);
    return TryGetNode<i64>(client.Get(), formatVersionPath, rpcTimeout, invoker)
        .Apply(BIND([=, client = client, path = path] (std::optional<i64> formatVersion) {
            ValidateFormatVersion(formatVersion, root.NodeId, path);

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

} // namespace NYql::NYtflow::NPrivate
