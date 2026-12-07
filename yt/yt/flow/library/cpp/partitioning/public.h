#pragma once

#include <yt/yt/flow/library/cpp/common/public.h>

#include <library/cpp/yt/memory/ref_counted.h>

namespace NYT::NFlow::NPartitioning {

DEFINE_ENUM(EPartitioningCriterion,
    (SinkChannels)
    (ResourceBalancing)
    (Cpu)
    (Memory)
    (Messages)
    (Bytes)
    (Timers)
    (Throughput)
    (ThroughputHold)
);

DECLARE_REFCOUNTED_STRUCT(TKeyCountPartitioningState);
DECLARE_REFCOUNTED_STRUCT(TComputationPartitioningState);
DECLARE_REFCOUNTED_STRUCT(TPartitioningCoordinatorState);
DECLARE_REFCOUNTED_CLASS(TPartitioningCoordinator);
DECLARE_REFCOUNTED_CLASS(TSourceGroupProfilers);

} // namespace NYT::NFlow::NPartitioning
