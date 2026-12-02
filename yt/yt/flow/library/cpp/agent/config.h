#pragma once

#include "public.h"

#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/core/ypath/public.h>

namespace NYT::NFlow::NAgent {

////////////////////////////////////////////////////////////////////////////////

struct TFlowAgentConfig
    : public NYTree::TYsonStruct
{
    //! Derived from the state root by the agent server configuration; not a YSON parameter.
    NYPath::TYPath PipelinesTablePath;
    //! Value of the `cluster` key column of the rows owned by this agent; not a YSON parameter.
    std::string Cluster;
    TDuration SnapshotPeriod;
    TDuration PollPeriod;
    int ScanBatchSize{};
    int PollConcurrency{};

    REGISTER_YSON_STRUCT(TFlowAgentConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFlowAgentConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgent
