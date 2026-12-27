#pragma once

#include <library/cpp/yson/node/node.h>

#include <yt/yql/providers/yt/lib/yt_token_resolver/yt_token_resolver.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_type_annotation.h>

#include <yt/yt/client/ypath/rich.h>
#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/ytree/public.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <utility>

namespace NYql {

struct TYtflowSettings;

} // namespace NYql


namespace NYql::NYtflow {

class TConfigClusters;

} // namespace NYql::NYtflow


namespace NYql::NYtflow::NPrivate {

// Resolves a database prefix and a topic path in the <account>/<path> format.
std::pair<TString, TString> GetLogbrokerRuntimePaths(
    const TString& database,
    const TString& topicPath);

void ThrowIfCanceled(const NYT::TCancelableContextPtr& context);

// Check cancellation when the callback is executed, not when it is wrapped.
template <class TResult, class... TArgs>
auto WrapCancelableAction(
    NYT::TCancelableContextPtr context,
    NYT::TCallback<TResult(TArgs...)> action);

template <class TResult>
TResult InvokeCancelableAction(
    NYT::TCancelableContextPtr context,
    NYT::TCallback<TResult()> action);

// On failure, cancel the context and drain all inputs before returning the error.
// Cancellation is requested through the context; the returned future is uncancelable.
NYT::TFuture<void> AwaitCompletion(
    TVector<NYT::TFuture<void>> futures,
    NYT::TCancelableContextPtr context);

void VisitExprCurrentEpoch(
    const TExprNode::TPtr& root, const TExprVisitPtrFunc& func);

TString CanonizeYtPath(
    TString path,
    const TYtflowSettings& config);

NYT::NYPath::TRichYPath CanonizeYtRichPath(
    TString path,
    const TYtflowSettings& config);

TString GetCanonicalPipelinePath(const TYtflowSettings& config);

TString ResolveLogbrokerConsumerPath(
    const TYtflowSettings& config,
    TString path);

NYT::NYPath::TRichYPath MakeYtProducerRichPath(
    TString path,
    const TString& queueCluster,
    const TYtflowSettings& config);

TString ResolvePipelineClusterName(
    const TYtflowSettings& config,
    const TConfigClusters& configClusters);

NYT::NYPath::TRichYPath MakeYtConsumerRichPath(
    const TYtflowSettings& config,
    const TConfigClusters& configClusters,
    TString path = {});

TString GetAuth(
    TString cluster,
    const TYtflowSettings& config,
    const TConfigClusters& configClusters,
    const IYtTokenResolver::TPtr& ytTokenResolver,
    const TCredentials& credentials);

TString MakeOperationTitle(const TYqlOperationOptions& operationOptions);

NYT::TNode MakeOperationDescription(
    const TYqlOperationOptions& operationOptions,
    const TYtflowSettings& config,
    const TConfigClusters& configClusters,
    TMaybe<TString> pipelinePath = {},
    bool isResultRun = false);

bool DoesOperationDescriptionMatchPipeline(
    const NYT::NYTree::IMapNodePtr& description,
    const TYtflowSettings& config,
    const TConfigClusters& configClusters);

} // namespace NYql::NYtflow::NPrivate

#define YQL_YTFLOW_UTILS_INL_H_
#include "yql_ytflow_utils-inl.h"
#undef YQL_YTFLOW_UTILS_INL_H_
