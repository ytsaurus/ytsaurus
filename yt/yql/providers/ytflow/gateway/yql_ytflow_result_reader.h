#pragma once

#include <yt/yql/providers/ytflow/provider/yql_ytflow_gateway.h>

#include <yt/yt/client/api/public.h>
#include <yt/yt/core/actions/cancelable_context.h>


namespace NYql::NYtflow {

struct TResultReadDescriptor
{
    TString OutputName;
    TString Path;
    TString ItemType;

    // Per PullQueue request.
    ui64 ResultReadMaxRowCount = 0;
    ui64 ResultReadMaxDataWeight = 0;

    ui64 ResultRowsLimit = 0;
    bool TruncateOnRowLimit = false;

    TDuration RpcTimeout;
    TDuration PollInterval;
};

// Called on the expression-transformer thread; descriptors own all their data.
TVector<TResultReadDescriptor> BuildResultReadDescriptors(
    const TExprNode::TPtr& node,
    const IYtflowGateway::TRunOptions& options);

NYT::TFuture<IYtflowGateway::TResultRunOperationResult> ReadResultOutputs(
    TVector<TResultReadDescriptor> descriptors,
    NYT::NApi::IClientPtr client,
    NYT::IInvokerPtr invoker,
    NYT::TCancelableContextPtr context);

} // namespace NYql::NYtflow
