#pragma once

#include <yt/yql/providers/ytflow/provider/yql_ytflow_pipeline_create_mode.h>

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/cypress_client/public.h>

#include <yt/yt/core/actions/public.h>

#include <yt/yt/core/ypath/public.h>
#include <yt/yt/core/ytree/public.h>

#include <library/cpp/yt/error/public.h>

#include <util/datetime/base.h>

#include <optional>

namespace NYql::NYtflow::NPrivate {

////////////////////////////////////////////////////////////////////////////////

NYT::NYTree::IAttributeDictionaryPtr MakeYqlPipelineRootAttributes();

struct TYqlPipelineRootInfo
{
    std::optional<i64> FormatVersion;

    bool IsExistingYqlPipeline() const;
};

// Validates the path, YQL marker and format of the resolved root without taking locks.
// Legacy YQL pipelines may have no format version.
NYT::TFuture<TYqlPipelineRootInfo> ValidateYqlPipelineRoot(
    const NYT::NApi::ITransactionPtr& transaction,
    NYT::NCypressClient::TNodeId nodeId,
    const NYT::NYPath::TYPath& pipelinePath,
    TDuration rpcTimeout,
    const NYT::IInvokerPtr& invoker);

struct TLockedYqlPipelineRoot
{
    NYT::NCypressClient::TNodeId NodeId;
    std::optional<i64> FormatVersion;
    bool ExistedBeforeDeployment = false;
};

// The caller keeps the transaction open through deployment. A conditional create
// claims a new root under this transaction. UpdateOnly leaves a missing path empty.
NYT::TFuture<std::optional<TLockedYqlPipelineRoot>> AcquireYqlPipelineMasterLock(
    const NYT::NApi::IClientPtr& client,
    const NYT::NApi::ITransactionPtr& transaction,
    const NYT::NYPath::TYPath& pipelinePath,
    EPipelineCreateMode mode,
    TDuration rpcTimeout,
    const NYT::IInvokerPtr& invoker);

// A validated existing root owns the pipeline name, including legacy roots without a format version.
bool DidYqlPipelineExistBeforeDeployment(const std::optional<TLockedYqlPipelineRoot>& root);

// A successful false result keeps the existing pipeline.
NYT::TErrorOr<bool> ShouldDeployPipeline(
    EPipelineCreateMode mode,
    bool pipelineExists,
    const TString& pipelinePath);

// Call under the master lock when proceeding with deployment to a legacy root.
NYT::TFuture<void> InitializeYqlPipelineFormatVersion(
    const NYT::NApi::IClientPtr& client,
    const NYT::NYPath::TYPath& pipelinePath,
    const TLockedYqlPipelineRoot& root,
    TDuration rpcTimeout,
    const NYT::IInvokerPtr& invoker);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYql::NYtflow::NPrivate
