#pragma once

#include <yt/yt/ytlib/controller_agent/public.h>

#include <yt/yt/ytlib/node_tracker_client/public.h>

#include <yt/yt/ytlib/scheduler/public.h>

namespace NYT::NScheduler {

////////////////////////////////////////////////////////////////////////////////

namespace NProto {

namespace NNode {

class TReqHeartbeat;
class TRspHeartbeat;

class TAllocationToAbort;

} // namespace NNode

class TAllocationStatus;

class TReqScheduleAllocationHeartbeat;
class TRspScheduleAllocationHeartbeat;

} // namespace NProto

////////////////////////////////////////////////////////////////////////////////

// NB: Please keep the range of values small as this type
// is used as a key of TEnumIndexedArray.
DEFINE_ENUM(EAllocationState,
    ((Scheduled)  (0))
    ((Waiting)    (1))
    ((Running)    (2))
    ((Finishing)  (3))
    ((Finished)   (4))
);

DEFINE_ENUM(ESchedulingSkipReason,
    ((Unknown)            (0))
    ((WaitingAllocations) (1))
    ((Throttling)         (2))
);

DEFINE_ENUM_UNKNOWN_VALUE(ESchedulingSkipReason, Unknown);

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(ESchedulerAlertType,
    ((UpdatePools)                                  ( 0))
    ((UpdateConfig)                                 ( 1))
    ((UpdateFairShare)                              ( 2))
    ((UpdateArchiveVersion)                         ( 3))
    ((SyncClusterDirectory)                         ( 4))
    ((UnrecognizedConfigOptions)                    ( 5))
    ((OperationsArchivation)                        ( 6))
    ((JobsArchivation)                              ( 7))
    ((UpdateNodesFailed)                            ( 8))
    ((NodesWithoutPoolTree)                         ( 9))
    ((SchedulerCannotConnect)                       (10))
    ((InvalidPoolTreeTemplateConfigSet)             (11))
    ((TooFewControllerAgentsAlive)                  (12))
    ((UpdateUserToDefaultPoolMap)                   (13))
    ((OperationAlertArchivation)                    (14))
    ((ManageSchedulingSegments)                     (15))
    ((UpdateSsdPriorityPreemptionMedia)             (16))
    ((FoundNodesWithUnsupportedPreemption)          (17))
    ((ArchiveIsOutdated)                            (18))
    ((ExperimentAssignmentError)                    (19))
    ((UnrecognizedPoolTreeConfigOptions)            (20))
    ((NodesWithInsufficientResourceLimits)          (21))
    ((OperationStuckInRemoval)                      (22))
    ((InvalidDefaultParentPool)                     (23))
    ((StaticPoolTreeConfigMismatch)                 (24))
);

DEFINE_ENUM(EOperationAlertType,
    ((UnusedTmpfsSpace)                             (0))
    ((LostIntermediateChunks)                       (1))
    ((LostInputChunks)                              (2))
    ((IntermediateDataSkew)                         (3))
    ((LongAbortedJobs)                              (4))
    ((ExcessiveDiskUsage)                           (5))
    ((ShortJobsDuration)                            (6))
    ((OperationSuspended)                           (7))
    ((ExcessiveJobSpecThrottling)                   (8))
    ((ScheduleJobTimedOut)                          (9))
    ((InvalidAcl)                                  (10))
    ((LowCpuUsage)                                 (11))
    ((HighCpuWait)                                 (30))
    ((OperationTooLong)                            (12))
    ((OperationPending)                            (13))
    ((OperationCompletedByUserRequest)             (14))
    ((OperationBannedInTentativeTree)              (15))
    ((OwnersInSpecIgnored)                         (16))
    ((OmittedInaccessibleColumnsInInputTables)     (17))
    ((LegacyLivePreviewSuppressed)                 (18))
    ((LowGpuUsage)                                 (19))
    ((LowGpuPower)                                 (29))
    ((LowGpuSMUsage)                               (35))
    ((LowGpuPowerOnWindow)                         (32))
    ((HighQueueTotalTimeEstimate)                  (20))
    ((AutoMergeDisabled)                           (21))
    ((InvalidatedJobsFound)                        (23))
    ((NoTablesWithEnabledDynamicStoreRead)         (24))
    ((UnusedMemory)                                (25))
    ((UserJobMonitoringLimited)                    (26))
    ((MemoryOverconsumption)                       (27))
    ((InvalidControllerRuntimeData)                (28))
    ((CustomStatisticsLimitExceeded)               (31))
    ((BaseLayerProbeFailed)                        (33))
    ((MtnExperimentFailed)                         (34))
    ((UseChunkSliceStatisticsDisabled)             (37))
    ((JobIsNotDeterministic)                       (38))
    ((IncompatibleStatistics)                      (39))
    ((UnavailableNetworkBandwidthToClusters)       (40))
    ((WriteBufferMemoryOverrun)                    (41))
    ((Unknown)                                     (42))
    ((SpecifiedCpuLimitIsTooSmall)                 (43))
    ((InvalidDataWeightPerJob)                     (44)) // COMPAT(apollo1321)
    ((InaccuratelyEstimatedCompressedDataSize)     (45))
    ((TooManySlicesInJobs)                         (46))
    ((SpecIsTooLarge)                              (47))
    ((HighJobThreadCount)                          (48))
    ((InconsistentJobCountAndPivotKeys)            (49))
);

DEFINE_ENUM_UNKNOWN_VALUE(EOperationAlertType, Unknown);

DEFINE_ENUM(EAgentToSchedulerOperationEventType,
    ((Completed)                (0))
    ((Suspended)                (1))
    ((Failed)                   (2))
    ((Aborted)                  (3))
    ((BannedInTentativeTree)    (4))
    ((InitializationFinished)   (5))
    ((PreparationFinished)      (6))
    ((MaterializationFinished)  (7))
    ((RevivalFinished)          (8))
    ((CommitFinished)           (9))
);

DEFINE_ENUM(ESchedulerToAgentOperationEventType,
    ((UpdateGroupedNeededResources) (0))
    ((UnregisterOperation)          (1))
    ((SuspendOperation)             (2))
    ((ResumeOperation)              (3))
);

DEFINE_ENUM(EControlQueue,
    (Default)
    (UserRequest)
    (MasterConnector)
    (StaticOrchid)
    (DynamicOrchid)
    (CommonPeriodicActivity)
    (OperationsPeriodicActivity)
    (SchedulerProfiling)
    (Operation)
    (AgentTracker)
    (NodeTracker)
    (OperationsCleaner)
    (Strategy)
    (EventLog)
    (Metering)
    (GpuAssignmentPlanUpdate)
);

DEFINE_ENUM(EControllerAgentPickStrategy,
    (Random)
    (MemoryUsageBalanced)
);

DEFINE_ENUM(ENodeState,
    (Unknown)
    (Offline)
    (Online)
);

DEFINE_ENUM(ESegmentedSchedulingMode,
    (Disabled)
    (LargeGpu)
);

DEFINE_ENUM(EGpuSchedulingModuleType,
    (DataCenter)
    (InfinibandCluster)
);

DEFINE_ENUM(EPolicyKind,
    (Classic)
    (Gpu)
);

// NB(eshcherbin): Temporary.
DEFINE_ENUM(EGpuSchedulingPolicyMode,
    (Noop)
    (DryRun)
    (Allocating)
);

// TODO(eshcherbin): Scheduling segments algorithm will be deprecated.
using ESchedulingSegmentModuleType = EGpuSchedulingModuleType;

DEFINE_ENUM(ESchedulingSegmentModulePreemptionHeuristic,
    (Greedy)
);

DEFINE_ENUM(EOperationPreemptionPriorityScope,
    (OperationOnly)
    (OperationAndAncestors)
);

DEFINE_ENUM(ESchedulingSegmentModuleAssignmentHeuristic,
    (MaxRemainingCapacity)
    (MinRemainingFeasibleCapacity)
);

static constexpr int MaxNodeShardCount = 64;

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EOperationManagementAction,
    (Suspend)
    (Resume)
    (Abort)
    (Complete)
    (UpdateParameters)
);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TStrategyTestingOptions)
DECLARE_REFCOUNTED_STRUCT(TOperationStuckCheckOptions)
DECLARE_REFCOUNTED_STRUCT(TStrategyConfig)
DECLARE_REFCOUNTED_STRUCT(TStrategyOperationControllerConfig)
DECLARE_REFCOUNTED_STRUCT(TStrategyControllerThrottling)
DECLARE_REFCOUNTED_STRUCT(TTreeTestingOptions)
DECLARE_REFCOUNTED_STRUCT(TStrategyTreeConfig)
DECLARE_REFCOUNTED_STRUCT(TDelayConfig)
DECLARE_REFCOUNTED_STRUCT(TTestingOptions)
DECLARE_REFCOUNTED_STRUCT(TOperationsCleanerConfig)
DECLARE_REFCOUNTED_STRUCT(TControllerAgentTrackerConfig)
DECLARE_REFCOUNTED_STRUCT(TResourceMeteringConfig)
DECLARE_REFCOUNTED_STRUCT(TPoolTreesTemplateConfig)
DECLARE_REFCOUNTED_STRUCT(TSchedulerConfig)
DECLARE_REFCOUNTED_STRUCT(TSchedulerBootstrapConfig)
DECLARE_REFCOUNTED_STRUCT(TSchedulerProgramConfig)
DECLARE_REFCOUNTED_STRUCT(TSchedulerIntegralGuaranteesConfig)
DECLARE_REFCOUNTED_STRUCT(TStrategySchedulingSegmentsConfig)
DECLARE_REFCOUNTED_STRUCT(TGpuSchedulingPolicyConfig)
DECLARE_REFCOUNTED_STRUCT(TGpuSchedulingPolicyModuleConfig)
DECLARE_REFCOUNTED_STRUCT(TGpuSchedulingPolicyTestingOptions)
DECLARE_REFCOUNTED_STRUCT(TStrategySsdPriorityPreemptionConfig)
DECLARE_REFCOUNTED_STRUCT(TStrategyDefaultGpuFullHostPreemptionConfig)
DECLARE_REFCOUNTED_STRUCT(TBatchOperationSchedulingConfig)
DECLARE_REFCOUNTED_STRUCT(TOperationOptions)

DECLARE_REFCOUNTED_STRUCT(TExperimentEffectConfig)
DECLARE_REFCOUNTED_STRUCT(TExperimentGroupConfig)
DECLARE_REFCOUNTED_STRUCT(TExperimentConfig)
DECLARE_REFCOUNTED_STRUCT(TExperimentAssignment)

DECLARE_REFCOUNTED_STRUCT(TExecNodeDescriptor)
using TExecNodeDescriptorMap = THashMap<NNodeTrackerClient::TNodeId, TExecNodeDescriptorPtr>;
DECLARE_REFCOUNTED_STRUCT(TRefCountedExecNodeDescriptorMap)

class TSchedulingTagFilter;

struct TModuleShareAndNetworkPriority;;

DECLARE_REFCOUNTED_STRUCT(TControllerScheduleAllocationResult)

struct TAllocationStartDescriptor;
struct TOperationControllerInitializeAttributes;

struct TPreemptedFor;

using TControllerEpoch = NControllerAgent::TControllerEpoch;
using TIncarnationId = NControllerAgent::TIncarnationId;
using TAgentId = NControllerAgent::TAgentId;
using TControllerAgentDescriptor = NControllerAgent::TControllerAgentDescriptor;

static constexpr TControllerEpoch InvalidControllerEpoch = TControllerEpoch(-1);

////////////////////////////////////////////////////////////////////////////////

extern const std::string CommittedAttribute;

////////////////////////////////////////////////////////////////////////////////

using TNetworkPriority = i8;

////////////////////////////////////////////////////////////////////////////////

// TODO(eshcherbin): Unify string constant definition style.
extern const std::string DefaultTreeAttributeName;
extern const std::string TreeConfigAttributeName;
extern const std::string IdAttributeName;
extern const std::string ParentIdAttributeName;

extern const NYPath::TYPath StrategyStatePath;
extern const NYPath::TYPath OldSegmentsStatePath;
extern const NYPath::TYPath LastMeteringLogTimePath;

////////////////////////////////////////////////////////////////////////////////

inline const std::string ProfilingPoolTreeKey{"tree"};

//! This differs from |ProfilingPoolTreeKey|, because in the context of exe_node
//! it may not be so obvious what `tree` means. So, we try to clarify it with
//! a more explicit label name.
inline const std::string ExeNodeProfilingPoolTreeKey{"pool_tree"};

inline const std::string ExeNodeProfilingUnknownPoolTreeName{"<unknown>"};

////////////////////////////////////////////////////////////////////////////////

inline const std::string InfinibandClusterNameKey{"infiniband_cluster_tag"};

////////////////////////////////////////////////////////////////////////////////

inline constexpr char DefaultOperationTag[] = "default";

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NScheduler
