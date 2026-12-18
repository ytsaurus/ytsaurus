#pragma once

#include "yql_ytflow_config_clusters.h"

#include <yt/yql/providers/ytflow/provider/yql_ytflow_configuration.h>

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/scheduler/public.h>

#include <yt/yt/core/actions/public.h>

#include <util/datetime/base.h>

#include <util/generic/vector.h>

#include <optional>

namespace NYql::NYtflow::NPrivate {

inline constexpr TStringBuf VanillaInfoAttribute = "_yql_ytflow_vanilla_info";

struct TPreviousPipelineRun
{
    NYT::NApi::IClientPtr RuntimeClient;
    TVector<NYT::NScheduler::TOperationId> OperationIds;
    std::optional<TString> MetadataAttribute;
};

// Reads the recorded runtime cluster and finds its unfinished operations,
// including operations started before their ids could be recorded.
NYT::TFuture<TPreviousPipelineRun> FindPreviousYqlPipelineRun(
    const NYT::NApi::IClientPtr& client,
    const TYtflowSettings::TConstPtr& config,
    const TConfigClusters::TPtr& configClusters,
    const NYT::TCallback<NYT::NApi::IClientPtr(const TString&)>& getRuntimeClient,
    TDuration rpcTimeout,
    const NYT::IInvokerPtr& invoker);

} // namespace NYql::NYtflow::NPrivate
