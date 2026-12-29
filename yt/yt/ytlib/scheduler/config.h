#pragma once

#include "public.h"

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/ytlib/chunk_client/public.h>

#include <yt/yt/ytlib/controller_agent/public.h>

#include <yt/yt/ytlib/object_client/public.h>

#include <yt/yt/ytlib/table_client/public.h>

#include <yt/yt/ytlib/security_client/public.h>

#include <yt/yt/client/formats/config.h>

#include <yt/yt/client/transaction_client/public.h>

#include <yt/yt/client/security_client/acl.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/client/node_tracker_client/public.h>

#include <yt/yt/core/rpc/config.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/permission.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/core/misc/arithmetic_formula.h>
#include <yt/yt/core/misc/config.h>

#include <yt/yt/core/phoenix/type_decl.h>

#include <yt/yt/library/erasure/public.h>

#include <yt/yt/library/formats/format.h>

#include <yt/yt/library/vector_hdrf/public.h>
#include <yt/yt/library/vector_hdrf/job_resources.h>

#include <yt/yt/server/node/exec_node/public.h>

namespace NYT::NScheduler {

////////////////////////////////////////////////////////////////////////////////

// Ratio of MaxWeight and MinWeight shouldn't lose precision.
const double MinSchedulableWeight = sqrt(std::numeric_limits<double>::epsilon());
const double MaxSchedulableWeight = 1.0 / MinSchedulableWeight;

////////////////////////////////////////////////////////////////////////////////

class TPoolName
{
public:
    TPoolName() = default;
    TPoolName(std::string pool, std::optional<std::string> parent);

    static const char Delimiter;

    std::string ToString() const;
    static TPoolName FromString(const std::string& value);

    const std::string& GetPool() const;
    const std::optional<std::string>& GetParentPool() const;
    const std::string& GetSpecifiedPoolName() const;

private:
    std::string Pool_;
    std::optional<std::string> ParentPool_;
};

void Deserialize(TPoolName& value, NYTree::INodePtr node);
void Deserialize(TPoolName& value, NYson::TYsonPullParserCursor* cursor);
void Serialize(const TPoolName& value, NYson::IYsonConsumer* consumer);

////////////////////////////////////////////////////////////////////////////////

struct TJobResourcesConfig
    : public NYTree::TYsonStruct
    , public NVectorHdrf::TJobResourcesConfig
{
    TJobResourcesConfigPtr Clone();

    TJobResourcesConfigPtr operator-();

    REGISTER_YSON_STRUCT(TJobResourcesConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobResourcesConfig)

////////////////////////////////////////////////////////////////////////////////

 struct TJobResourcesWithDiskConfig
    : public TJobResourcesConfig
 {
    std::optional<i64> DiskSpace;

    REGISTER_YSON_STRUCT(TJobResourcesWithDiskConfig);

    static void Register(TRegistrar registrar);
 };

 DEFINE_REFCOUNTED_TYPE(TJobResourcesWithDiskConfig)

////////////////////////////////////////////////////////////////////////////////

struct TCommonPreemptionConfig
    : public virtual NYTree::TYsonStruct
{
    // The following options are applied recursively, i.e. the effective value for an element
    // is taken from the configuration of the nearest ancestor (incl. the element itself)
    // that has the option explicitly specified.
    // However, if an explicit value is specified for an operation, it cannot overwrite its
    // parent's effective value unless the operation's value is more conservative (e.g. longer timeout).
    std::optional<double> FairShareStarvationTolerance;
    std::optional<TDuration> FairShareStarvationTimeout;

    TJobResourcesConfigPtr NonPreemptibleResourceUsageThreshold;

    REGISTER_YSON_STRUCT(TCommonPreemptionConfig);

    static void Register(TRegistrar registrar);
};

struct TPoolPreemptionConfig
    : public TCommonPreemptionConfig
{
    std::optional<bool> EnableAggressiveStarvation;
    std::optional<bool> AllowAggressivePreemption;

    // NB(eshcherbin): Intended for testing purposes only.
    // Should not be used in real clusters, unless something extraordinary happens.
    bool AllowNormalPreemption;

    REGISTER_YSON_STRUCT(TPoolPreemptionConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPoolPreemptionConfig)

////////////////////////////////////////////////////////////////////////////////

struct TOffloadingPoolSettingsConfig
    : public NYTree::TYsonStruct
{
    std::optional<std::string> Pool;

    std::optional<double> Weight;

    bool Tentative;

    TJobResourcesConfigPtr ResourceLimits;

    REGISTER_YSON_STRUCT(TOffloadingPoolSettingsConfig);

    static void Register(TRegistrar registrar);
};

DECLARE_REFCOUNTED_TYPE(TOffloadingPoolSettingsConfig)
DEFINE_REFCOUNTED_TYPE(TOffloadingPoolSettingsConfig)

using TOffloadingSettings = THashMap<std::string, TOffloadingPoolSettingsConfigPtr>;

static const inline TOffloadingSettings EmptyOffloadingSettings = {};

////////////////////////////////////////////////////////////////////////////////

struct TSchedulableConfig
    : public virtual NYTree::TYsonStruct
{
    std::optional<double> Weight;

    // Specifies resource limits in absolute values.
    TJobResourcesConfigPtr ResourceLimits;

    TBooleanFormula SchedulingTagFilter;

    REGISTER_YSON_STRUCT(TSchedulableConfig);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

struct TExtendedSchedulableConfig
    : public TSchedulableConfig
{
    std::optional<std::string> Pool;

    REGISTER_YSON_STRUCT(TExtendedSchedulableConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TExtendedSchedulableConfig)

////////////////////////////////////////////////////////////////////////////////

struct TEphemeralSubpoolConfig
    : public NYTree::TYsonStruct
{
    NVectorHdrf::ESchedulingMode Mode;

    std::optional<int> MaxRunningOperationCount;
    std::optional<int> MaxOperationCount;

    TJobResourcesConfigPtr ResourceLimits;

    REGISTER_YSON_STRUCT(TEphemeralSubpoolConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TEphemeralSubpoolConfig)

////////////////////////////////////////////////////////////////////////////////

struct TPoolIntegralGuaranteesConfig
    : public NYTree::TYsonStruct
{
    NVectorHdrf::EIntegralGuaranteeType GuaranteeType;

    TJobResourcesConfigPtr ResourceFlow;

    TJobResourcesConfigPtr BurstGuaranteeResources;

    std::optional<double> RelaxedShareMultiplierLimit;

    bool CanAcceptFreeVolume;
    std::optional<bool> ShouldDistributeFreeVolumeAmongChildren;

    REGISTER_YSON_STRUCT(TPoolIntegralGuaranteesConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPoolIntegralGuaranteesConfig)

////////////////////////////////////////////////////////////////////////////////

// This config contains options allowed in pool preset configs.
struct TPoolPresetConfig
    : public TPoolPreemptionConfig
{
    bool AllowRegularAllocationsOnSsdNodes;

    bool EnableLightweightOperations;

    TJobResourcesConfigPtr ResourceLimitsOvercommitTolerance;

    REGISTER_YSON_STRUCT(TPoolPresetConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPoolPresetConfig)

////////////////////////////////////////////////////////////////////////////////

struct TPoolConfig
    : public TSchedulableConfig
    , public TPoolPresetConfig
{
    NVectorHdrf::ESchedulingMode Mode;

    std::optional<int> MaxRunningOperationCount;
    std::optional<int> MaxOperationCount;

    std::vector<EFifoSortParameter> FifoSortParameters;

    bool ForbidImmediateOperations;

    bool CreateEphemeralSubpools;

    std::optional<TEphemeralSubpoolConfigPtr> EphemeralSubpoolConfig;

    std::optional<TDuration> HistoricUsageAggregationPeriod;

    THashSet<std::string> AllowedProfilingTags;

    std::optional<bool> EnableByUserProfiling;

    NObjectClient::TAbcConfigPtr Abc;

    // Specifies guaranteed resources in absolute values.
    TJobResourcesConfigPtr StrongGuaranteeResources;

    TPoolIntegralGuaranteesConfigPtr IntegralGuarantees;

    bool EnableDetailedLogs;

    std::vector<std::string> ConfigPresets;
    // COMPAT(omgronny)
    std::optional<std::string> ConfigPreset;

    // Overrides the same option in tree config.
    std::optional<bool> EnableFairShareTruncationInFifoPool;

    bool EnableStepFunctionForGangOperations;

    //! Inherited by the whole subtree unless a descendant pool overrides it.
    std::optional<bool> EnableFifoChildrenReorderingForGuaranteeUtilization;

    THashMap<std::string, std::string> MeteringTags;

    TOffloadingSettings OffloadingSettings;

    std::optional<bool> AllowIdleCpuPolicy;

    bool ComputePromisedGuaranteeFairShare;

    std::optional<bool> EnablePrioritySchedulingSegmentModuleAssignment;

    std::optional<std::string> RedirectToCluster;

    bool EnablePriorityStrongGuaranteeAdjustment;
    bool EnablePriorityStrongGuaranteeAdjustmentDonorship;

    bool AlwaysAllowGangOperations;

    std::optional<TDuration> WaitingForResourcesOnNodeTimeout;

    bool AllowChildrenGuarantees;

    void Validate(const std::string& poolName);

    REGISTER_YSON_STRUCT(TPoolConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPoolConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTentativeTreeEligibilityConfig
    : public NYTree::TYsonStruct
{
    // The number of jobs of a task that have to finish before we allow any more
    // jobs to start in a tentative tree. After this many jobs finish, we start
    // making decisions on that task being eligible for the tree (or not).
    int SampleJobCount;

    // Maximum ratio between average job duration in a tentative tree to that in
    // other (non-tentative) trees. Exceeding this ratio will render a task
    // ineligible for the tentative tree.
    double MaxTentativeJobDurationRatio;

    // If either average job duration in the tentative tree or average job
    // duration other trees is shorter that this, they're not compared (i.e. the
    // #MaxTentativeJobDurationRatio is not checked).
    TDuration MinJobDuration;

    bool IgnoreMissingPoolTrees;

    REGISTER_YSON_STRUCT(TTentativeTreeEligibilityConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTentativeTreeEligibilityConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSamplingConfig
    : public virtual NYTree::TYsonStruct
{
    //! The probability for each particular row to remain in the output.
    std::optional<double> SamplingRate;

    //! A seed for the random generator used for sampling.
    //! Makes the set of sampled chunks deterministic for a fixed input.
    std::optional<ui64> SamplingSeed;

    //! An option regulating the total data slice count during the sampling job creation procedure.
    //! It should not be used normally and left only for manual setup in marginal cases.
    //! If not set, it is overridden with MaxTotalSliceCount from controller agent options.
    std::optional<i64> MaxTotalSliceCount;

    //! Size of IO block to consider when calculating the lower bound for sampling job size.
    i64 IOBlockSize;

    REGISTER_YSON_STRUCT(TSamplingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSamplingConfig)

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EPackingMetricType,
    ((Angle)       (0))
    ((AngleLength) (1))
);

struct TStrategyPackingConfig
    : public virtual NYTree::TYsonStruct
{
    bool Enable;

    EPackingMetricType Metric;

    int MaxBetterPastSnapshots;
    double AbsoluteMetricValueTolerance;
    double RelativeMetricValueTolerance;
    int MinWindowSizeForSchedule;
    int MaxHeartbeatWindowSize;
    TDuration MaxHeartbeatAge;

    REGISTER_YSON_STRUCT(TStrategyPackingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStrategyPackingConfig)

////////////////////////////////////////////////////////////////////////////////

struct TStrategyOperationSpec
    : public TSchedulableConfig
    , public TCommonPreemptionConfig
    , public virtual NPhoenix::TPolymorphicBase
{
    std::optional<std::string> Pool;

    //! This options have higher priority than Pool and other options
    //! defined in this class.
    THashMap<std::string, TExtendedSchedulableConfigPtr> SchedulingOptionsPerPoolTree;

    //! Pool trees to schedule operation in.
    //! Operation will be scheduled in default tree (if any) if this parameter
    //! is not specified.
    std::optional<THashSet<std::string>> PoolTrees;

    // NB(eshcherbin): This limit is only checked once every fair share update. Finer throttling is achieved
    // via the "per node shard" limit in controller config.
    //! Limit on the number of concurrent calls to ScheduleAllocation of single controller.
    std::optional<int> MaxConcurrentControllerScheduleAllocationCalls;

    //! If set and several regular pool trees have been specified, then the scheduler will choose
    //! one of those trees based on some heuristic, and all jobs will be scheduled only in the chosen tree.
    //! This option can't be used simultaneously with TentativePoolTrees or UseDefaultTentativePoolTrees;
    bool ScheduleInSingleTree;

    bool ConsiderGuaranteesForSingleTree;

    //! Tentative pool trees to schedule operation in.
    //! Operation's job will be scheduled to these pool trees as long as they're
    //! not much slower than those in other (non-tentative) trees.
    //! If TentativePoolTrees is not empty, PoolTrees must not be empty, too.
    std::optional<THashSet<std::string>> TentativePoolTrees;

    //! Probing pool tree to schedule probing jobs in.
    //! Scheduler will occasionally launch probing jobs in this tree.
    std::optional<std::string> ProbingPoolTree;

    //! Enables using default tentative pool trees from scheduler config. It has effect only if TentativePoolTrees is not specified.
    bool UseDefaultTentativePoolTrees;

    // Config for tentative pool tree eligibility - the part of the scheduler that decides
    // whether a job should (or shouldn't) be launched in a pool tree marked as tentative.
    TTentativeTreeEligibilityConfigPtr TentativeTreeEligibility;

    int UpdatePreemptibleAllocationsListLoggingPeriod;

    std::optional<std::string> CustomProfilingTag;

    // COMPAT(eshcherbin)
    std::optional<int> MaxUnpreemptibleRunningAllocationCount;

    bool TryAvoidDuplicatingJobs;

    int MaxSpeculativeJobCountPerTask;
    int MaxProbingJobCountPerTask;

    std::optional<double> ProbingRatio;

    EPreemptionMode PreemptionMode;

    std::optional<ESchedulingSegment> SchedulingSegment;
    std::optional<THashSet<std::string>> SchedulingModules;
    //! Restricts new full-host gang bindings in the GPU policy to modules with matching tags.
    TBooleanFormula SchedulingModuleTagFilter;

    bool EnableLimitingAncestorCheck;

    bool IsGang;

    TTestingOperationOptionsPtr TestingOperationOptions;

    bool EraseTreesWithPoolLimitViolations;

    bool ApplySpecifiedResourceLimitsToDemand;

    //! Allow to run operation's jobs with cpu_policy=idle.
    std::optional<bool> AllowIdleCpuPolicy;

    REGISTER_YSON_STRUCT(TStrategyOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TStrategyOperationSpec, 0x22fc73fa);
};

DEFINE_REFCOUNTED_TYPE(TStrategyOperationSpec)

////////////////////////////////////////////////////////////////////////////////

struct TJobIOConfig
    : public NYTree::TYsonStruct
{
    NTableClient::TTableReaderConfigPtr TableReader;
    NTableClient::TTableWriterConfigPtr TableWriter;
    NTableClient::TTableWriterConfigPtr DynamicTableWriter;

    NFormats::TControlAttributesConfigPtr ControlAttributes;

    NApi::TFileWriterConfigPtr ErrorFileWriter;

    i64 BufferRowCount;
    std::optional<bool> UseAdaptiveRowCount;
    i64 AdaptiveRowCountUpperBound;
    std::optional<int> PipeCapacity;
    bool UseDeliveryFencedPipeWriter;

    int PipeIOPoolSize;

    NChunkClient::TBlockCacheConfigPtr BlockCache;

    struct TTestingOptions
        : public NYTree::TYsonStruct
    {
        TDuration PipeDelay;

        REGISTER_YSON_STRUCT(TTestingOptions);

        static void Register(TRegistrar registrar);
    };

    TIntrusivePtr<TTestingOptions> Testing;

    REGISTER_YSON_STRUCT(TJobIOConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobIOConfig)
DEFINE_REFCOUNTED_TYPE(TJobIOConfig::TTestingOptions)

////////////////////////////////////////////////////////////////////////////////

struct TDelayConfig
    : public NYTree::TYsonStruct
{
    TDuration Duration;
    EDelayType Type;

    REGISTER_YSON_STRUCT(TDelayConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDelayConfig)

////////////////////////////////////////////////////////////////////////////////

struct TPatchSpecProtocolTestingOptions
    : public NYTree::TYsonStruct
{
    // Scheduler.
    TDelayConfigPtr DelayBeforeCypressFlush;
    TDelayConfigPtr DelayBeforeApply;

    // Controller.
    bool FailValidate;
    bool FailApply;
    bool FailRevive;
    TDelayConfigPtr DelayInsideApply;

    REGISTER_YSON_STRUCT(TPatchSpecProtocolTestingOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPatchSpecProtocolTestingOptions)

////////////////////////////////////////////////////////////////////////////////

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EDelayInsideOperationCommitStage,
    (Start)
    (Stage1)
    (Stage2)
    (Stage3)
    (Stage4)
    (Stage5)
    (Stage6)
    (Stage7)
);

DEFINE_ENUM(ECancelationStage,
    (ColumnarStatisticsFetch)
);

DEFINE_ENUM(EControllerFailureType,
    (None)
    (AssertionFailureInPrepare)
    (ExceptionThrownInOnJobCompleted)
);

DEFINE_ENUM(ETestingSpeculativeLaunchMode,
    (None)
    (Once)
    (Always)
);

struct TTestingOperationOptions
    : public NYTree::TYsonStruct
{
    //! The following delays are used inside the operation controller.

    TDelayConfigPtr ScheduleAllocationDelay;
    TDelayConfigPtr InsideScheduleAllocationDelay;

    std::optional<TDuration> DelayInsideOperationCommit;
    std::optional<EDelayInsideOperationCommitStage> DelayInsideOperationCommitStage;
    bool NoDelayOnSecondEntranceToCommit;

    std::optional<TDuration> DelayInsideInitialize;

    std::optional<TDuration> DelayInsidePrepare;

    std::optional<TDuration> DelayInsideRevive;

    std::optional<TDuration> DelayInsideSuspend;

    std::optional<TDuration> DelayInsideMaterialize;

    //! The following delays are used inside the scheduler.

    TDelayConfigPtr ScheduleAllocationDelayScheduler;

    TDelayConfigPtr DelayInsideMaterializeScheduler;

    TDelayConfigPtr DelayBeforePreemptionForThisOperation;

    TDelayConfigPtr DelayBeforeAllocationPreemption;

    std::optional<TDuration> DelayInsideAbort;

    std::optional<TDuration> DelayInsideRegisterAllocationsFromRevivedOperation;

    std::optional<TDuration> DelayInsideValidateRuntimeParameters;

    std::optional<TDuration> DelayBeforeStart;

    std::optional<i64> AllocationSize;

    std::optional<TDuration> AllocationReleaseDelay;

    //! Intentionally fails the operation controller. Used only for testing purposes.
    std::optional<EControllerFailureType> ControllerFailure;

    std::optional<ECancelationStage> CancelationStage;

    TDelayConfigPtr SettleJobDelay;

    std::optional<double> ScheduleAllocationCpuMultiplier;

    std::optional<TDuration> BuildJobSpecProtoDelay;

    std::optional<TDuration> FailOperationDelay;

    bool FailSettleJobRequests;

    ETestingSpeculativeLaunchMode TestingSpeculativeLaunchMode;

    bool LogResidualCustomJobMetricsOnTermination;

    bool TestJobSpeculationTimeout;

    //! Crashes controller agent without safe core.
    //! Think twice before using!
    bool CrashControllerAgent;

    bool ThrowExceptionDuringOperationAbort;

    TPatchSpecProtocolTestingOptionsPtr PatchSpecProtocol;

    REGISTER_YSON_STRUCT(TTestingOperationOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTestingOperationOptions)

////////////////////////////////////////////////////////////////////////////////

// TODO(gritukan): Move some of the heuristics options from NControllerAgent::TJobSplitterConfig here.
struct TJobSplitterConfig
    : public NYTree::TYsonStruct
{
    bool EnableJobSplitting;

    bool EnableJobSpeculation;

    std::optional<TDuration> MinJobTime;
    std::optional<i64> MinTotalDataWeight;
    std::optional<double> ExecToPrepareTimeRatio;
    std::optional<double> NoProgressJobTimeToAveragePrepareTimeRatio;

    std::optional<int> MaxJobsPerSplit;
    std::optional<int> MaxInputTableCount;

    std::optional<double> ResidualJobFactor;
    std::optional<int> ResidualJobCountMinThreshold;

    REGISTER_YSON_STRUCT(TJobSplitterConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobSplitterConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSlowStartConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    int StartingJobCount;
    double SampleRatio;
    int GrowthFactor;

    REGISTER_YSON_STRUCT(TSlowStartConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSlowStartConfig)

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(ESingleChunkTeleportStrategy,
    ((Disabled) (0))
    ((Enabled)  (1))
);

struct TAutoMergeConfig
    : public NYTree::TYsonStruct
{
    TJobIOConfigPtr JobIO;

    std::optional<i64> MaxIntermediateChunkCount;
    std::optional<i64> ChunkCountPerMergeJob;
    i64 ChunkSizeThreshold;
    EAutoMergeMode Mode;

    //! Whether intermediate chunks should be allocated in intermediate data account.
    bool UseIntermediateDataAccount;

    //! Whether shallow merge is enabled. Shallow merge optimizes merging output
    //! tables, as it doesn't require serializing and deserializing data to do it.
    bool EnableShallowMerge;

    //! Whether we allow unknown chunk meta extensions during shallow merge. Useful only
    //! when EnableShallowMerge is set to true.
    bool AllowUnknownExtensions;

    //! Maximum number of blocks allowed in the merged chunks. Useful only when EnableShallowMerge
    //! is set to true.
    std::optional<i64> MaxBlockCount;

    //! Minimum data weight per chunk for shallow merge job. Useful only when EnableShallowMerge
    //! is set to true.
    i64 ShallowMergeMinDataWeightPerChunk;

    ESingleChunkTeleportStrategy SingleChunkTeleportStrategy;

    //! On forced completion, teleport unmerged chunks to output tables.
    bool EnableTeleportRemainingChunks;

    REGISTER_YSON_STRUCT(TAutoMergeConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAutoMergeConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTmpfsVolumeConfig
    : public NYTree::TYsonStruct
{
    i64 Size;
    std::string Path;

    REGISTER_YSON_STRUCT(TTmpfsVolumeConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTmpfsVolumeConfig)

////////////////////////////////////////////////////////////////////////////////

struct TNbdDiskConfig
    : public NYTree::TYsonStruct
{
    //! Params to connect to chosen data nodes.
    TDuration DataNodeRpcTimeout;
    std::optional<std::string> DataNodeAddress;

    //! Params for NBD requests to data nodes.
    TDuration DataNodeNbdServiceRpcTimeout;
    TDuration DataNodeNbdServiceMakeTimeout;

    //! Params to get suitable data nodes from master.
    TDuration MasterRpcTimeout;
    int MinDataNodeCount;
    int MaxDataNodeCount;

    //! Number of TCP connections to use for NBD RPC requests.
    int MultiplexingParallelism;

    REGISTER_YSON_STRUCT(TNbdDiskConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TNbdDiskConfig)

struct TDeprecatedDiskRequestConfig
    : public NYTree::TYsonStruct
{
    //! Required disk space in bytes, may be enforced as a limit.
    i64 DiskSpace;

    //! Limit for disk inodes.
    std::optional<i64> InodeCount;

    std::optional<std::string> MediumName;
    std::optional<int> MediumIndex;
    std::optional<std::string> Account;

    //! Use Network Block Device (NBD) disk.
    TNbdDiskConfigPtr NbdDisk;

    TDeprecatedDiskRequestConfig& operator=(const TStorageRequestBase& config);
    TDeprecatedDiskRequestConfig& operator=(const TDiskRequestConfig& config);
    TDeprecatedDiskRequestConfig& operator=(const TLocalDiskRequest& config);
    TDeprecatedDiskRequestConfig& operator=(const TNbdDiskRequest& config);

    REGISTER_YSON_STRUCT(TDeprecatedDiskRequestConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDeprecatedDiskRequestConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobShell
    : public NYTree::TYsonStruct
{
    std::string Name;

    std::string Subcontainer;

    std::vector<std::string> Owners;

    REGISTER_YSON_STRUCT(TJobShell);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobShell)

////////////////////////////////////////////////////////////////////////////////

struct TUserJobMonitoringConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    //! Requests a set of sensors.
    std::vector<std::string> SensorNames;

    //! Shortcut to request all GPU sensors.
    bool RequestGpuMonitoring;

    bool UseOperationIdBasedDescriptorsForGangsJobs;

    REGISTER_YSON_STRUCT(TUserJobMonitoringConfig);

    static void Register(TRegistrar registrar);

private:
    static const std::vector<std::string>& GetDefaultSensorNames();
};

DEFINE_REFCOUNTED_TYPE(TUserJobMonitoringConfig)

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EProfilingBinary,
    ((JobProxy)         (0))
    ((UserJob)          (1))
);

DEFINE_ENUM(EProfilerType,
    ((Cpu)              (0))
    ((Memory)           (1))
    ((PeakMemory)       (2))
    ((Cuda)             (3))
);

struct TJobProfilerSpec
    : public NYTree::TYsonStruct
{
    //! Binary to profile.
    EProfilingBinary Binary;

    //! Resource to profile.
    EProfilerType Type;

    //! Probability of profiler enabling.
    double ProfilingProbability;

    //! Number of the samples per second.
    int SamplingFrequency;

    //! If true, profile will be symbolized by llvm-symbolizer.
    bool RunExternalSymbolizer;

    REGISTER_YSON_STRUCT(TJobProfilerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobProfilerSpec)

void ToProto(NControllerAgent::NProto::TJobProfilerSpec* protoJobProfilerSpec, const TJobProfilerSpec& jobProfilerSpec);
void FromProto(TJobProfilerSpec* jobProfilerSpec, const NControllerAgent::NProto::TJobProfilerSpec& protoJobProfilerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TColumnarStatisticsConfig
    : public NYTree::TYsonStruct
{
    std::optional<bool> Enabled;

    NTableClient::EColumnarStatisticsFetcherMode Mode;

    REGISTER_YSON_STRUCT(TColumnarStatisticsConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TColumnarStatisticsConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobExperimentConfig
    : public NYTree::TYsonStruct
{
    //! The base layer used in the treatment jobs of the experiment.
    std::optional<NYPath::TYPath> BaseLayerPath;

    //! The network project used in the treatment jobs of the experiment.
    std::optional<std::string> NetworkProject;

    //! Do not run any more treatment jobs if the `MaxFailedTreatmentJobs` of them failed.
    int MaxFailedTreatmentJobs;

    //! Use the treatment configuration for all subsequent jobs
    //! if the probing job completed successfully.
    bool SwitchOnExperimentSuccess;

    //! If true the alert is set even if some of non-probing jobs have failed too.
    //! By default the alert is set only when all failed jobs are probing.
    //! Thus, the level of false positives is reduced.
    bool AlertOnAnyTreatmentFailure;

    REGISTER_YSON_STRUCT(TJobExperimentConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobExperimentConfig)

////////////////////////////////////////////////////////////////////////////////

struct TCudaProfilerEnvironment
    : public NYTree::TYsonStruct
{
    std::string PathEnvironmentVariableName;

    std::string PathEnvironmentVariableValue;

    REGISTER_YSON_STRUCT(TCudaProfilerEnvironment);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCudaProfilerEnvironment)

////////////////////////////////////////////////////////////////////////////////

struct TJobFailsTolerance
    : public NYTree::TYsonStruct
{
    //! If exit code does not match any of the mentioned
    //! it is matched for unknown.
    int MaxFailsUnknownExitCode;

    //! If no exit code is provided this value is
    //! used as maximum.
    int MaxFailsNoExitCode;

    //! Maximum allowed failures with a given exit code.
    //! Note that MaxFailedJobCount is still applied to
    //! the total number of failures regardless of exit code.
    THashMap<int, int> MaxFailsPerKnownExitCode;

    REGISTER_YSON_STRUCT(TJobFailsTolerance);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobFailsTolerance);

////////////////////////////////////////////////////////////////////////////////

struct TFastIntermediateMediumTableWriterConfig
    : public NYTree::TYsonStruct
{
    int MinUploadReplicationFactor;
    std::optional<int> DirectUploadNodeCount;
    int UploadReplicationFactor;
    NErasure::ECodec ErasureCodec;
    bool EnableStripedErasure;

    REGISTER_YSON_STRUCT(TFastIntermediateMediumTableWriterConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFastIntermediateMediumTableWriterConfig)

////////////////////////////////////////////////////////////////////////////////

struct TOperationSpecBase
    : public TStrategyOperationSpec
{
    //! Account holding intermediate data produces by the operation.
    std::string IntermediateDataAccount;

    //! Codec used for compressing intermediate output during shuffle.
    NCompression::ECodec IntermediateCompressionCodec;

    //! Replication factor for intermediate data.
    int IntermediateDataReplicationFactor;

    //! Direct upload replication factor for intermediate data.
    std::optional<int> IntermediateDirectUploadNodeCount;

    //! Minimum replication factor for intermediate data.
    int MinIntermediateDataReplicationFactor;

    //! SyncOnClose option for intermediate data.
    bool IntermediateDataSyncOnClose;

    std::string IntermediateDataMediumName;

    //! Table writer config for the data that will be written to the fast medium (SSD) in the default intermediate account.
    TFastIntermediateMediumTableWriterConfigPtr FastIntermediateMediumTableWriterConfig;

    //! Limit for the data that will be written to the fast medium (SSD) in the default intermediate account.
    i64 FastIntermediateMediumLimit;

    //! Account for job nodes and operation files (stderrs and input contexts of failed jobs).
    std::string DebugArtifactsAccount;

    //! What to do during initialization if some chunks are unavailable.
    EUnavailableChunkAction UnavailableChunkStrategy;

    //! What to do during operation progress when some chunks get unavailable.
    EUnavailableChunkAction UnavailableChunkTactics;

    i64 MaxDataWeightPerJob;
    i64 MaxPrimaryDataWeightPerJob;

    //! Strict limit for job input compressed data size. May not affect input
    //! slicing.
    i64 MaxCompressedDataSizePerJob;

    i64 MaxPrimaryCompressedDataSizePerJob;

    //! Once this limit is reached the operation fails.
    int MaxFailedJobCount;

    //! Note that MaxFailedJobCount still applies first.
    TJobFailsTolerancePtr JobFailsTolerance;

    //! Maximum number of saved stderr per job type.
    int MaxStderrCount;

    //! Maximum number of saved coredumps info per job type.
    int MaxCoreInfoCount;

    TDuration JobProxyRefCountedTrackerLogPeriod;

    //! An arbitrary user-provided string that is, however, logged by the scheduler.
    std::optional<std::string> Title;

    //! Limit on operation execution time.
    std::optional<TDuration> TimeLimit;

    //! Timeout to gracefully fail jobs after timeout limit exceeded.
    TDuration TimeLimitJobFailTimeout;

    //! Users that can change operation parameters, e.g abort or suspend it.
    std::optional<std::vector<std::string>> Owners;

    //! ACL for operation.
    //! It can consist of "allow"-only ACE-s with "read", "manage" and "administer" permissions.
    std::optional<NSecurityClient::TSerializableAccessControlList> Acl;

    //! ACO name in the "operations" namespace.
    std::optional<std::string> AcoName;

    //! Add the "read" and "manage" rights for the authenticated_user to |Acl|.
    std::optional<bool> AddAuthenticatedUserToAcl;

    //! A storage keeping YSON map that is hidden under ACL in Cypress. It will be exported
    //! to all user jobs via environment variables.
    NYTree::IMapNodePtr SecureVault;

    //! This flag enables secure vault variables in job shell.
    bool EnableSecureVaultVariablesInJobShell;

    //! If true, scheduler will issue a temporary token for the authenticated user which allows
    //! accessing the host cluster. This token will be removed after the operation is finished.
    //! The value of the token will be added to the operation's secure vault with the key defined
    //! in the option below.
    bool IssueTemporaryToken;
    //! Key to be used for adding temporary token to the secure vault. Defaults to YT_TOKEN.
    std::string TemporaryTokenEnvironmentVariableName;

    //! Suspend operation in case of jobs failed due to account limit exceeded.
    bool SuspendOperationIfAccountLimitExceeded;

    //! Suspend operation right after the materialization phase.
    bool SuspendOperationAfterMaterialization;

    //! If total input data weight of operation is less, we disable locality timeouts.
    //! Also disables partitioned data balancing for small operations.
    i64 MinLocalityInputDataWeight;

    //! Various auto-merge knobs.
    TAutoMergeConfigPtr AutoMerge;

    TLogDigestConfigPtr JobProxyMemoryDigest;
    std::optional<double> JobProxyResourceOverdraftMemoryMultiplier;

    //! Allow memory reservations below tmpfs capacity.
    bool EnableAdaptiveTmpfsMemoryReserve;

    //! If set to true, any aborted/failed job will result in operation fail.
    bool FailOnJobRestart;

    //! Whether jobs of this operation can be interrupted gracefully.
    bool EnableJobInterrupts;

    // TODO(gritukan): Deprecate.
    bool EnableJobSplitting;

    //! If set to true, erasure chunks are forcefully sliced into data parts,
    //! and only then sliced by row indices. This should deal with locality issues,
    //! but leads to an 12x memory consumption in controller at worst case scenario.
    bool SliceErasureChunksByParts;

    //! Option controlling the presence of a legacy live preview.
    //! If set to std::nullopt, live preview is enabled depending on
    //! presence of user in LegacyLivePreviewUserBlacklist.
    std::optional<bool> EnableLegacyLivePreview;

    //! These fields are not used in scheduler but specified in order
    //! to not appear in unrecognized spec.
    NYTree::IMapNodePtr StartedBy;

    // TODO(gritukan@): Drop it in favor of `Annotations["description"]'.
    NYTree::IMapNodePtr Description;

    NYTree::IMapNodePtr Annotations;

    //! If true, enables the columnar statistics machinery to estimate job sizes.
    //! Note that turning this on may significantly affect workload partitioning for existing operations.
    bool UseColumnarStatistics;

    //! If true, enables more accurate job size estimation for operations on tables with key bounds.
    //! This is achieved by computing more precise data weights for slices with non-trivial limits based on data node block key bounds.
    //! Note that turning this on might significantly affect workload partitioning for existing operations.
    bool UseChunkSliceStatistics;

    //! If true, enables more accurate input chunks [un]compressed data size estimation.
    bool EnableReadSizeEstimation;

    //! If true, node is banned each time a job is failed there.
    bool BanNodesWithFailedJobs;

    // If true, job failed at a banned node is considered aborted.
    bool IgnoreJobFailuresAtBannedNodes;

    // If true, operations fails if all available nodes get banned.
    bool FailOnAllNodesBanned;

    TSamplingConfigPtr Sampling;

    //! If set, operation will be accessible through the scheduler API calls under this name
    //! (it should start with an asterisk).
    std::optional<std::string> Alias;

    //! If true, then omits columns that are inaccessible due to columnar ACL restriction instead of
    //! failing the operation.
    bool OmitInaccessibleColumns;

    //! If true, allows readers to omit rows that are inaccessible due to RL ACL.
    //! Otherwise, fails the operation in case RL ACL is not empty on one of
    //! the tables for the authenticated user.
    bool OmitInaccessibleRows;

    //! These tags are propagated to all operation outputs (unless overridden).
    std::vector<NSecurityClient::TSecurityTag> AdditionalSecurityTags;

    //! Timeout of waiting job start on the host.
    std::optional<TDuration> WaitingJobTimeout;

    //! Force running speculative job after this timeout. Has lower priority than `JobSpeculationTimeout`
    //! from TUserJobSpec.
    std::optional<TDuration> JobSpeculationTimeout;

    //! Should match the atomicity of output dynamic tables.
    NTransactionClient::EAtomicity Atomicity;

    //! Estimate size of writer's buffer using the formula: data block writer * optimal block size.
    bool EnableWriteBufferSizeEstimation;

    //! If explicitly set, overrides the default behaviour or locking output dynamic tables depending
    //! on their atomicity.
    std::optional<bool> LockOutputDynamicTables;

    //! Allows writing to dynamic tables for users without explicit permit.
    bool AllowOutputDynamicTables;

    TJobCpuMonitorConfigPtr JobCpuMonitor;

    //! If explicitly false, then data from dynamic stores of dynamic tables should not be read.
    std::optional<bool> EnableDynamicStoreRead;

    //! Describes suitable controller agent tag for operation.
    std::string ControllerAgentTag;

    //! Description of possible shells for operation jobs.
    std::vector<TJobShellPtr> JobShells;

    TJobSplitterConfigPtr JobSplitter;

    TSlowStartConfigPtr SlowStart;

    //! Explicitly specified names of experiments.
    std::optional<std::vector<std::string>> ExperimentOverrides;

    //! Enable trace log level for operation controller.
    bool EnableTraceLogging;

    //! Columnar statistics config for input tables.
    TColumnarStatisticsConfigPtr InputTableColumnarStatistics;

    //! Columnar statistics config for user files.
    TColumnarStatisticsConfigPtr UserFileColumnarStatistics;

    //! Enable job proxy tracing for all jobs.
    bool ForceJobProxyTracing;

    //! If true, operation is suspended when job failed.
    bool SuspendOnJobFailure;

    NYTree::IMapNodePtr JobTestingOptions;

    //! Enable code generated comparator.
    //! Currently used by simple sort job and partition sort job.
    bool EnableCodegenComparator;

    //! Enable virtual sandbox.
    //! Allow access to all immutable files via NBD.
    bool EnableVirtualSandbox;

    bool DisableRbindRootVolume;

    NChunkClient::EChunkAvailabilityPolicy ChunkAvailabilityPolicy;

    //! Delay for performing sanity checks for operations (useful in tests).
    TDuration SanityCheckDelay;

    //! List of the enabled profilers.
    std::vector<TJobProfilerSpecPtr> Profilers;

    //! Default base layer used if no other layers are requested.
    std::optional<NYPath::TYPath> DefaultBaseLayerPath;

    //! The setup for the experimental jobs.
    TJobExperimentConfigPtr JobExperiment;

    bool AdjustDynamicTableDataSlices;

    //! If set, the operation tries to run jobs with row counts divisible by this number.
    //! Generic, but only supported by operations for which you can specify ordered=%true (Map, Merge, MapReduce, Erase).
    //! NB: Disables job interrupts and chunk teleportation. Cannot be used together with input sampling.
    std::optional<i64> BatchRowCount;

    //! If explicitly true, allow remote copy of tables with hunk columns.
    std::optional<bool> BypassHunkRemoteCopyProhibition;

    //! If true, allow best-effort remote copy of dynamic input tables whose
    //! tablets are neither frozen nor unmounted.
    bool AllowUnfrozenInputTables;

    //! Options for cuda profiler.
    std::optional<NYPath::TYPath> CudaProfilerLayerPath;

    THashMap<std::string, std::string> CudaProfilerEnvironmentVariables;
    // COMPAT(omgronnny)
    TCudaProfilerEnvironmentPtr CudaProfilerEnvironment;

    //! Read input tables via exec node.
    bool ReadViaExecNode;

    //! If |true| shell environment would not inherit variables
    //! starting with "YT_" such as "YT_JOB_ID"
    bool IgnoreYTVariablesInShellEnvironment;

    //! If |false|, scheduler will ignore offloading settings defined for ancestor pools.
    bool AllowOffloading;

    //! If |true|, scheduler will fail the operation if any of specified pools doesn't exist.
    std::optional<bool> RequireSpecifiedPoolsExistence;

    bool UseClusterThrottlers;

    //! If |true|, exec node will reuse allocation for multiple jobs.
    std::optional<bool> EnableMultipleJobsInAllocation;

    //! If |false|, bulk insert into an indexed table will not update index.
    bool UpdateSecondaryIndex;

    REGISTER_YSON_STRUCT(TOperationSpecBase);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TOperationSpecBase, 0xf0494353);
};

DEFINE_REFCOUNTED_TYPE(TOperationSpecBase)

////////////////////////////////////////////////////////////////////////////////

struct TTaskOutputStreamConfig
    : public NYTree::TYsonStruct
{
    NTableClient::TTableSchemaPtr Schema;

    REGISTER_YSON_STRUCT(TTaskOutputStreamConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTaskOutputStreamConfig)

////////////////////////////////////////////////////////////////////////////////

struct TVolumeMount
    : public NYTree::TYsonStruct
{
    std::string VolumeId;
    std::filesystem::path MountPath;
    bool ReadOnly;

    REGISTER_YSON_STRUCT(TVolumeMount);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TVolumeMount)

////////////////////////////////////////////////////////////////////////////////

struct TLayer
    : public NYTree::TYsonStruct
{
    NYPath::TRichYPath Path;

    REGISTER_YSON_STRUCT(TLayer);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TLayer)

////////////////////////////////////////////////////////////////////////////////

//! +-------------------+---------------------+---------------------+
//! | Value / Behaviour | Success             | Failure             |
//! +-------------------+---------------------+---------------------+
//! | Always            | Restart the sidecar | Restart the sidecar |
//! | OnFailure         | Do nothing          | Restart the sidecar |
//! | FailOnError       | Do nothing          | Fail the job        |
//! +-------------------+---------------------+---------------------+
DEFINE_ENUM(ESidecarRestartPolicy,
    (Always)
    (OnFailure)
    (FailOnError)
);

////////////////////////////////////////////////////////////////////////////////

struct TGracefulShutdownSpec
    : public NYTree::TYsonStruct
{
    std::string Signal;

    std::optional<TDuration> Timeout;

    REGISTER_YSON_STRUCT(TGracefulShutdownSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TGracefulShutdownSpec)

////////////////////////////////////////////////////////////////////////////////

struct TSidecarJobSpec
    : public NYTree::TYsonStruct
{
    std::string Command;

    std::optional<double> CpuLimit;
    std::optional<i64> MemoryLimit;

    //! If this field is unset, the system will try to use the DockerImage of
    //! the main job.
    std::optional<std::string> DockerImage;

    ESidecarRestartPolicy RestartPolicy;

    TGracefulShutdownSpecPtr GracefulShutdown;

    std::vector<TVolumeMountPtr> SidecarVolumeMounts;

    REGISTER_YSON_STRUCT(TSidecarJobSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSidecarJobSpec)

////////////////////////////////////////////////////////////////////////////////

struct TCollectiveOptions
    : public NYTree::TYsonStruct
{
    int Size;

    REGISTER_YSON_STRUCT(TCollectiveOptions);
    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCollectiveOptions)

////////////////////////////////////////////////////////////////////////////////

struct TStorageRequestBase
    : public NYTree::TYsonStruct
{
    i64 DiskSpace;

    TStorageRequestBase& operator=(TDeprecatedDiskRequestConfigPtr& oldRequest);

    REGISTER_YSON_STRUCT(TStorageRequestBase);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStorageRequestBase)

struct TTmpfsStorageRequest
    : public TStorageRequestBase
{
    // COMPAT (krasovav)
    std::optional<int> TmpfsIndex;

    REGISTER_YSON_STRUCT(TTmpfsStorageRequest);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTmpfsStorageRequest)

struct TDiskRequestConfig
    : public TStorageRequestBase
{
    //! Limit for disk inodes.
    std::optional<i64> InodeCount;

    std::optional<std::string> MediumName;
    std::optional<int> MediumIndex;
    std::optional<std::string> Account;

    TStorageRequestBase& operator=(TDeprecatedDiskRequestConfigPtr& oldRequest);

    REGISTER_YSON_STRUCT(TDiskRequestConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDiskRequestConfig)

struct TLocalDiskRequest
    : public TDiskRequestConfig
{
    TStorageRequestBase& operator=(TDeprecatedDiskRequestConfigPtr& oldRequest);

    REGISTER_YSON_STRUCT(TLocalDiskRequest);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TLocalDiskRequest)

struct TNbdDiskRequest
    : public TDiskRequestConfig
{
    TNbdDiskConfigPtr NbdDisk;

    TStorageRequestBase& operator=(TDeprecatedDiskRequestConfigPtr& oldRequest);
    REGISTER_YSON_STRUCT(TNbdDiskRequest);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TNbdDiskRequest)

DEFINE_POLYMORPHIC_YSON_STRUCT_FOR_ENUM(StorageRequestConfig, NExecNode::EVolumeType, TStorageRequestBase,
    ((LocalDisk)    (TLocalDiskRequest))
    ((Nbd)          (TNbdDiskRequest))
    ((Tmpfs)        (TTmpfsStorageRequest))
);

////////////////////////////////////////////////////////////////////////////////

struct TVolume
    : public NYTree::TYsonStruct
{
    std::optional<TStorageRequestConfig> DiskRequest;

    std::vector<TLayerPtr> Layers;

    //! Add node-selected layers to a non-root volume.
    bool EnableNodeLayers;

    //! If true, the volume can be reused between sequential jobs within the same allocation.
    //! This avoids re-creating the volume for each job.
    bool AllowReusing;

    REGISTER_YSON_STRUCT(TVolume);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TVolume)

////////////////////////////////////////////////////////////////////////////////

struct TUserJobSpec
    : public NYTree::TYsonStruct
    , public virtual NPhoenix::TPolymorphicBase
{
    std::string Command;

    std::string TaskTitle;

    std::vector<NYPath::TRichYPath> FilePaths;
    // COMPAT(krasovav)
    std::vector<NYPath::TRichYPath> DeprecatedLayerPaths;

    std::optional<NFormats::TFormat> Format;
    std::optional<NFormats::TFormat> InputFormat;
    std::optional<NFormats::TFormat> OutputFormat;

    std::vector<TTaskOutputStreamConfigPtr> OutputStreams;

    std::optional<bool> EnableInputTableIndex;

    THashMap<std::string, std::string> Environment;

    //! Environment variables inherited from the docker image config. Unlike
    //! |Environment|, they are passed to jobs verbatim, without |$(...)|-pattern
    //! substitution. Filled in by the controller agent during spec enrichment.
    //! User variables from |Environment| and the cluster-wide controller agent
    //! environment always win over these.
    THashMap<std::string, std::string> DockerImageEnvironment;

    double CpuLimit;
    int GpuLimit;
    int PortCount;
    std::optional<TDuration> JobTimeLimit;
    TDuration PrepareTimeLimit;
    i64 MemoryLimit;
    //! If set, overrides both of the next two values.
    std::optional<double> MemoryReserveFactor;
    double UserJobMemoryDigestDefaultValue;
    double UserJobMemoryDigestLowerBound;
    std::optional<double> UserJobResourceOverdraftMemoryMultiplier;

    TLogDigestConfigPtr JobProxyMemoryDigest;
    std::optional<double> JobProxyResourceOverdraftMemoryMultiplier;

    bool IgnoreMemoryReserveFactorLessThanOne;

    bool IncludeMemoryMappedFiles;

    bool UseYamrDescriptors;
    bool CheckInputFullyConsumed;

    i64 MaxStderrSize;

    i64 CustomStatisticsCountLimit;

    // COMPAT(ignat)
    std::optional<i64> TmpfsSize;
    std::optional<std::string> TmpfsPath;

    // COMPAT(krasovav)
    std::vector<TTmpfsVolumeConfigPtr> DeprecatedTmpfsVolumes;

    // COMPAT(ignat)
    std::optional<i64> DiskSpaceLimit;
    std::optional<i64> InodeLimit;

    // COMPAT(krasovav)
    TDeprecatedDiskRequestConfigPtr DeprecatedDiskRequest;

    bool CopyFiles;

    //! Flag showing that user code is guaranteed to be deterministic.
    bool Deterministic;

    //! This flag forces creation of memory cgroup for user job and getting memory usage statistics from this cgroup.
    //! Makes sense only with Porto environment.
    bool UsePortoMemoryTracking;

    //! This flag currently makes sense only for Porto environment.
    //! It forces setting container CPU limit on slot container equal to CpuLimit provided in task spec
    //! and overrides setting in operation options.
    bool SetContainerCpuLimit;

    //! Forcefully run job with proper ulimit -c in order to enable core dump collection.
    //! This option should not be used outside tests.
    bool ForceCoreDump;

    std::optional<std::string> InterruptionSignal;
    bool SignalRootProcessOnly;

    bool EnableSetupCommands;
    bool EnableGpuLayers;

    std::optional<std::string> CudaToolkitVersion;

    //! Enables running GPU check.
    //! This option applicable only in case of separate root volume.
    bool EnableGpuCheck;

    TCollectiveOptionsPtr CollectiveOptions;

    //! Force running speculative job after this timeout. Has higher priority than `JobSpeculationTimeout`
    //! from TOperationBaseSpec.
    std::optional<TDuration> JobSpeculationTimeout;

    //! Name of the network project to use in job.
    std::optional<std::string> NetworkProject;

    //! Configures |enable_porto| setting for user job containers.
    //! If not given, then the global default from controller agent's config is used.
    std::optional<EEnablePorto> EnablePorto;

    //! If true, then a job is considered failed once is produces a core dump.
    bool FailJobOnCoreDump;

    //! If true, RootFS in user job is writable.
    // COMPAT(artemagafonov): RootFS is always writable, so the flag should be removed after the update of all nodes.
    bool MakeRootFSWritable;

    //! Enable mount of fuse device to user job container.
    bool EnableFuse;

    //! If true, job proxy looks through all the user job allocations
    //! via reading /proc/$PID/smaps and checks, whether they belong to
    //! file in tmpfs. This allows not to account memory for mapped files
    //! from tmpfs twice.
    bool UseSMapsMemoryTracker;

    //! Describes user job monitoring settings.
    TUserJobMonitoringConfigPtr Monitoring;

    std::optional<NYPath::TYPath> SystemLayerPath;

    //! The docker image to use in the operation.
    std::optional<std::string> DockerImage;

    //! If set, overrides |Profilers| from operation spec.
    std::optional<std::vector<TJobProfilerSpecPtr>> Profilers;

    bool RedirectStdoutToStderr;

    bool EnableDebugCommandLineArguments;

    bool EnableRpcProxyInJobProxy;
    bool EnableShuffleServiceInJobProxy;
    int RpcProxyWorkerThreadPoolSize;

    bool StartQueueConsumerRegistrationManager;

    bool FailOnJobRestart;

    THashSet<EExtraEnvironment> ExtraEnvironment;

    std::optional<TDuration> ArchiveTtl;

    bool CloseStdoutIfUnused;

    bool EnableFixedUserId;

    //! Map consisting of pairs <sidecar_name, sidecar_spec>.
    THashMap<std::string, TSidecarJobSpecPtr> Sidecars;

    //! Restrict places allowed for porto volumes and layers.
    bool RestrictPortoPlace;

    THashMap<std::string, TVolumePtr> Volumes;
    std::vector<TVolumeMountPtr> JobVolumeMounts;

private:
    bool IsFirstIterationPostprocessorComplete = false;

public:
    void InitEnableInputTableIndex(int inputTableCount, TJobIOConfigPtr jobIOConfig);

    REGISTER_YSON_STRUCT(TUserJobSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TUserJobSpec, 0x79afb872);
};

DEFINE_REFCOUNTED_TYPE(TUserJobSpec)

////////////////////////////////////////////////////////////////////////////////

struct TMandatoryUserJobSpec
    : public TUserJobSpec
{
    REGISTER_YSON_STRUCT(TMandatoryUserJobSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TMandatoryUserJobSpec, 0x90adb891);
};

DEFINE_REFCOUNTED_TYPE(TMandatoryUserJobSpec)

////////////////////////////////////////////////////////////////////////////////

struct TOptionalUserJobSpec
    : public TUserJobSpec
{
    bool IsNontrivial() const;

    REGISTER_YSON_STRUCT(TOptionalUserJobSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TOptionalUserJobSpec, 0x90adad80);
};

DEFINE_REFCOUNTED_TYPE(TOptionalUserJobSpec)

////////////////////////////////////////////////////////////////////////////////

struct TGangOptions
    : public NYTree::TYsonStruct
{
    std::optional<int> Size;

    REGISTER_YSON_STRUCT(TGangOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TGangOptions)

////////////////////////////////////////////////////////////////////////////////

struct TVanillaTaskSpec
    : public TMandatoryUserJobSpec
{
    //! Number of jobs that will be run in this task. This field is mandatory.
    int JobCount;

    TJobIOConfigPtr JobIO;

    std::vector<NYPath::TRichYPath> OutputTablePaths;

    // TODO(coteeq): RestartExitCode is a generalization of RestartCompletedJobs.
    std::optional<int> RestartExitCode;

    bool RestartCompletedJobs;

    TGangOptionsPtr GangOptions;

    REGISTER_YSON_STRUCT(TVanillaTaskSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TVanillaTaskSpec, 0x2bbc0210);
};

DEFINE_REFCOUNTED_TYPE(TVanillaTaskSpec)

////////////////////////////////////////////////////////////////////////////////

struct TInputQueryFilterOptions
    : public virtual NYTree::TYsonStruct
{
    bool EnableChunkFilter;
    bool EnableRowFilter;

    REGISTER_YSON_STRUCT(TInputQueryFilterOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TInputQueryFilterOptions)

////////////////////////////////////////////////////////////////////////////////

struct TInputQueryOptions
    : public virtual NYTree::TYsonStruct
{
    bool UseSystemColumns;

    REGISTER_YSON_STRUCT(TInputQueryOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TInputQueryOptions)

////////////////////////////////////////////////////////////////////////////////

struct TInputlyQueryableSpec
    : public virtual NYTree::TYsonStruct
{
    std::optional<std::string> InputQuery;
    std::optional<NTableClient::TTableSchema> InputSchema;
    TInputQueryFilterOptionsPtr InputQueryFilterOptions;
    TInputQueryOptionsPtr InputQueryOptions;

    REGISTER_YSON_STRUCT(TInputlyQueryableSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TInputlyQueryableSpec)

////////////////////////////////////////////////////////////////////////////////

struct TOperationWithUserJobSpec
    : public virtual NYTree::TYsonStruct
{
    std::optional<NYPath::TRichYPath> StderrTablePath;
    NTableClient::TBlobTableWriterConfigPtr StderrTableWriter;

    std::optional<NYPath::TRichYPath> CoreTablePath;
    NTableClient::TBlobTableWriterConfigPtr CoreTableWriter;

    bool EnableCudaGpuCoreDump;

    REGISTER_YSON_STRUCT(TOperationWithUserJobSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TOperationWithUserJobSpec)

////////////////////////////////////////////////////////////////////////////////

struct TSimpleOperationSpecBase
    : public TOperationSpecBase
{
    //! During sorted merge, the controller tries to ensure that large, connected
    //! groups of chunks are partitioned into tasks of this size or greater.
    //! However, this number is merely an estimate; some tasks may still be
    //! smaller or significantly larger in some cases.
    std::optional<i64> DataWeightPerJob;

    //! Recommendation for job input compressed data size.
    std::optional<i64> CompressedDataSizePerJob;

    std::optional<int> JobCount;
    std::optional<int> MaxJobCount;

    std::optional<int> MaxDataSlicesPerJob;

    bool ForceJobSizeAdjuster;
    bool ForceAllowJobInterruption;

    TDuration LocalityTimeout;
    TJobIOConfigPtr JobIO;

    //! COMPAT(apollo1321): remove in 25.3.
    bool StrictDataWeightPerJobVerification;

    REGISTER_YSON_STRUCT(TSimpleOperationSpecBase);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TSimpleOperationSpecBase, 0x7819ae12);
};

DEFINE_REFCOUNTED_TYPE(TSimpleOperationSpecBase)

////////////////////////////////////////////////////////////////////////////////

struct TOperationWithInputSpec
    : public virtual NYTree::TYsonStruct
{
    std::vector<NYPath::TRichYPath> InputTablePaths;

    REGISTER_YSON_STRUCT(TOperationWithInputSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TOperationWithInputSpec, 0xd4e68bb7);
};

DEFINE_REFCOUNTED_TYPE(TOperationWithInputSpec)

////////////////////////////////////////////////////////////////////////////////

struct TUnorderedOperationSpecBase
    : public virtual TSimpleOperationSpecBase
    , public TInputlyQueryableSpec
    , public virtual TOperationWithInputSpec
{
    REGISTER_YSON_STRUCT(TUnorderedOperationSpecBase);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TUnorderedOperationSpecBase, 0x79aafe77);
};

DEFINE_REFCOUNTED_TYPE(TUnorderedOperationSpecBase)

////////////////////////////////////////////////////////////////////////////////

struct TMapOperationSpec
    : public TUnorderedOperationSpecBase
    , public TOperationWithUserJobSpec
{
    TMandatoryUserJobSpecPtr Mapper;
    std::vector<NYPath::TRichYPath> OutputTablePaths;
    bool Ordered;

    REGISTER_YSON_STRUCT(TMapOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TMapOperationSpec, 0x4aa00f9d);
};

DEFINE_REFCOUNTED_TYPE(TMapOperationSpec)

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EMergeMode,
    (Sorted)
    (Ordered)
    (Unordered)
);

struct TMergeOperationSpec
    : public virtual TSimpleOperationSpecBase
    , public virtual TOperationWithInputSpec
{
    NYPath::TRichYPath OutputTablePath;
    EMergeMode Mode;
    bool CombineChunks;
    bool ForceTransform;

    ESchemaInferenceMode SchemaInferenceMode;

    REGISTER_YSON_STRUCT(TMergeOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TMergeOperationSpec, 0x646bd8cb);
};

DEFINE_REFCOUNTED_TYPE(TMergeOperationSpec)

////////////////////////////////////////////////////////////////////////////////

struct TUnorderedMergeOperationSpec
    : public TUnorderedOperationSpecBase
    , public TMergeOperationSpec
{
    ESingleChunkTeleportStrategy SingleChunkTeleportStrategy;

    REGISTER_YSON_STRUCT(TUnorderedMergeOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TUnorderedMergeOperationSpec, 0x969d7fbc);
};

DEFINE_REFCOUNTED_TYPE(TUnorderedMergeOperationSpec)

////////////////////////////////////////////////////////////////////////////////

struct TOrderedMergeOperationSpec
    : public TMergeOperationSpec
    , public TInputlyQueryableSpec
{
    REGISTER_YSON_STRUCT(TOrderedMergeOperationSpec);

    static void Register(TRegistrar)
    { }

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TOrderedMergeOperationSpec, 0xff44f136);
};

////////////////////////////////////////////////////////////////////////////////

struct TSortedOperationSpec
    : public virtual NYTree::TYsonStruct
{
    NTableClient::TSortColumns MergeBy;
    std::optional<i64> MinManiacDataWeight;

    REGISTER_YSON_STRUCT(TSortedOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TSortedOperationSpec, 0xaa7471bf);
};

DEFINE_REFCOUNTED_TYPE(TSortedOperationSpec)

////////////////////////////////////////////////////////////////////////////////

DEFINE_REFCOUNTED_TYPE(TOrderedMergeOperationSpec)

struct TSortedMergeOperationSpec
    : public TMergeOperationSpec
    , public TSortedOperationSpec
{
    REGISTER_YSON_STRUCT(TSortedMergeOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TSortedMergeOperationSpec, 0x213a54d6);
};

DEFINE_REFCOUNTED_TYPE(TSortedMergeOperationSpec)

////////////////////////////////////////////////////////////////////////////////

struct TEraseOperationSpec
    : public TSimpleOperationSpecBase
{
    NYPath::TRichYPath TablePath;
    bool CombineChunks;
    ESchemaInferenceMode SchemaInferenceMode;

    REGISTER_YSON_STRUCT(TEraseOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TEraseOperationSpec, 0xbaec2ff5);
};

DEFINE_REFCOUNTED_TYPE(TEraseOperationSpec)

////////////////////////////////////////////////////////////////////////////////

struct TReduceOperationSpec
    : public TSimpleOperationSpecBase
    , public TOperationWithUserJobSpec
    , public TSortedOperationSpec
{
    TMandatoryUserJobSpecPtr Reducer;
    std::vector<NYPath::TRichYPath> InputTablePaths;
    std::vector<NYPath::TRichYPath> OutputTablePaths;

    NTableClient::TSortColumns ReduceBy;
    NTableClient::TSortColumns SortBy;
    NTableClient::TSortColumns JoinBy;

    std::optional<bool> EnableKeyGuarantee;

    std::vector<NTableClient::TLegacyOwningKey> PivotKeys;

    bool ValidateKeyColumnTypes;

    bool ConsiderOnlyPrimarySize;

    bool SliceForeignChunks;

    std::optional<i64> ForeignTableLookupKeysThreshold;
    std::optional<i64> ForeignTableLookupDataWeightThreshold;

    REGISTER_YSON_STRUCT(TReduceOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TReduceOperationSpec, 0x7353c0af);
};

DEFINE_REFCOUNTED_TYPE(TReduceOperationSpec)

////////////////////////////////////////////////////////////////////////////////

struct TSortOperationSpecBase
    : public TOperationSpecBase
{
    std::vector<NYPath::TRichYPath> InputTablePaths;

    //! Amount of (uncompressed) data to be distributed to one partition.
    //! It used only to determine partition count.
    std::optional<i64> PartitionDataWeight;
    std::optional<int> PartitionCount;

    //! Maximum data weight of a partition after merging physical partitions.
    std::optional<i64> PartitionDataWeightForMerging;

    //! Maximum number of child partitions of a partition.
    std::optional<int> MaxPartitionFactor;

    //! Amount of data weight to be given to a single partition job.
    std::optional<i64> DataWeightPerPartitionJob;

    //! Amount of compressed data size to be given to a single partition job.
    std::optional<i64> CompressedDataSizePerPartitionJob;

    std::optional<int> PartitionJobCount;

    //! Hard limit on the number of partition jobs (map jobs in map-reduce).
    //! Unlike |PartitionJobCount|, which pins the exact job count,
    //! this option only caps the job count inferred from data size heuristics.
    std::optional<int> MaxPartitionJobCount;

    //! Data size per shuffle job.
    i64 DataWeightPerShuffleJob;

    i64 DataWeightPerIntermediatePartitionJob;

    //! Limit number of chunk slices per shuffle job.
    i64 MaxChunkSlicePerShuffleJob;

    i64 MaxChunkSlicePerIntermediatePartitionJob;

    //! The expected ratio of data size after partitioning to data size before partitioning.
    //! For sort operations, this is always 1.0.
    double MapSelectivityFactor;

    double ShuffleStartThreshold;
    double MergeStartThreshold;

    TDuration SimpleSortLocalityTimeout;
    TDuration SimpleMergeLocalityTimeout;

    TDuration PartitionLocalityTimeout;
    TDuration SortLocalityTimeout;
    TDuration MergeLocalityTimeout;

    TJobIOConfigPtr PartitionJobIO;
    // Also works for ReduceCombiner if present.
    TJobIOConfigPtr SortJobIO;
    TJobIOConfigPtr MergeJobIO;

    int ShuffleNetworkLimit;

    //! Hard limit on the number of data slices in shuffle pool.
    int MaxShuffleDataSliceCount;

    //! Hard limit on the number of shuffle jobs.
    int MaxShuffleJobCount;

    //! Hard limit on the total number of data slices in all merge pool.
    int MaxMergeDataSliceCount;

    NTableClient::TSortColumns SortBy;

    //! If |true| then the scheduler attempts to distribute partition jobs evenly
    //! (w.r.t. the uncompressed input data size) across the cluster to balance IO
    //! load during the subsequent shuffle stage.
    bool EnablePartitionedDataBalancing;

    //! If |true| then unavailable intermediate chunks are regenerated by restarted jobs.
    //! Otherwise operation waits for them to become available again (or fails, according to
    //! unavailable chunk tactics).
    bool EnableIntermediateOutputRecalculation;

    std::optional<i64> DataWeightPerSortedJob;

    std::vector<NTableClient::TLegacyOwningKey> PivotKeys;

    double PartitionSizeFactor;

    // Desired number of samples per partition.
    int SamplesPerPartition;

    // This option is used for partition/partition_map and sorted_reduce/sorted_merge jobs.
    bool ForceJobSizeAdjuster;

    bool EnableSharedJobSizeAdjuster;

    std::optional<bool> EnableFinalPartitionsMerging;

    bool UsePushBasedShuffle;

    REGISTER_YSON_STRUCT(TSortOperationSpecBase);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TSortOperationSpecBase, 0xdd19ecde);
};

DEFINE_REFCOUNTED_TYPE(TSortOperationSpecBase)

////////////////////////////////////////////////////////////////////////////////

struct TSortOperationSpec
    : public TSortOperationSpecBase
{
    NYPath::TRichYPath OutputTablePath;

    ESchemaInferenceMode SchemaInferenceMode;

    //! Hard limit on the size of allowed input data weight.
    i64 MaxInputDataWeight;

    REGISTER_YSON_STRUCT(TSortOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TSortOperationSpec, 0xa6709f80);
};

DEFINE_REFCOUNTED_TYPE(TSortOperationSpec)

////////////////////////////////////////////////////////////////////////////////

struct TMapReduceOperationSpec
    : public TSortOperationSpecBase
    , public TInputlyQueryableSpec
    , public TOperationWithUserJobSpec
{
    std::vector<NYPath::TRichYPath> OutputTablePaths;

    std::vector<std::string> ReduceBy;

    TOptionalUserJobSpecPtr Mapper;
    TOptionalUserJobSpecPtr ReduceCombiner;
    TMandatoryUserJobSpecPtr Reducer;

    bool ForceReduceCombiners;

    // First `MapperOutputTableCount` tables will be constructed from
    // mapper's output to file handlers #4, #7, ...
    int MapperOutputTableCount;

    // Turn map phase into ordered map.
    bool Ordered;

    // Enable table indices and schematization in case of trivial mapper.
    // TODO(levysotsky): Remove this option after successful deploy to production.
    // It is necessary only for emergency switching off.
    bool EnableTableIndexIfHasTrivialMapper;

    bool DisableSortedInputInReducer;

    // When the mapper is trivial, this option enables key sampling to compute pivot keys.
    // The input table's data is divided into continuous parts that are then
    // distributed across jobs. This approach provides a guarantee similar to
    // that of the reduce operation.
    bool ComputePivotKeysFromSamples;

public:
    bool HasNontrivialMapper() const;
    bool HasNontrivialReduceCombiner() const;
    bool HasSchemafulIntermediateStreams() const;

    REGISTER_YSON_STRUCT(TMapReduceOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TMapReduceOperationSpec, 0x99837bbc);
};

DEFINE_REFCOUNTED_TYPE(TMapReduceOperationSpec)

////////////////////////////////////////////////////////////////////////////////

struct TRemoteCopyOperationSpec
    : public TSimpleOperationSpecBase
{
    std::optional<std::string> ClusterName;
    std::optional<std::string> NetworkName;
    std::optional<NNodeTrackerClient::TNetworkPreferenceList> Networks;
    // TODO(max42): do we still need this?
    NApi::NNative::TConnectionCompoundConfigPtr ClusterConnection;
    std::vector<NYPath::TRichYPath> InputTablePaths;
    NYPath::TRichYPath OutputTablePath;
    bool CopyAttributes;
    std::optional<std::vector<std::string>> AttributeKeys;
    // COMPAT(coteeq): Gentle runtime switch.
    bool ForceCopySystemAttributes;

    // Specifies how many chunks to read/write concurrently.
    int Concurrency;

    // Specifies buffer size for blocks of one chunk.
    // At least one block will be read so this buffer size can be violated
    // if block is bigger than this value.
    i64 BlockBufferSize;

    ESchemaInferenceMode SchemaInferenceMode;

    //! For testing purposes only.
    TDuration DelayInCopyChunk;

    //! If a part of erasure chunk was not read within this timeout, repair starts.
    TDuration ErasureChunkRepairDelay;

    //! If true, erasure chunks could be repaired during copy if some of the parts
    //! are missing at the source cluster.
    bool RepairErasureChunks;

    //! If true, jobs will never open a channel to masters and will always use
    //! remote master caches.
    bool UseRemoteMasterCaches;

    // COMPAT(yuryalekseev)
    bool AllowClusterConnection;

    REGISTER_YSON_STRUCT(TRemoteCopyOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TRemoteCopyOperationSpec, 0x3c0ce9c0);
};

DEFINE_REFCOUNTED_TYPE(TRemoteCopyOperationSpec)

////////////////////////////////////////////////////////////////////////////////

struct TVanillaOperationSpec
    : public TOperationSpecBase
    , public TOperationWithUserJobSpec
{
    //! Map consisting of pairs <task_name, task_spec>.
    THashMap<std::string, TVanillaTaskSpecPtr> Tasks;

    REGISTER_YSON_STRUCT(TVanillaOperationSpec);

    static void Register(TRegistrar registrar);

private:
    PHOENIX_DECLARE_OPAQUE_TYPE(TVanillaOperationSpec, 0x001004fe);
};

DEFINE_REFCOUNTED_TYPE(TVanillaOperationSpec)

////////////////////////////////////////////////////////////////////////////////

struct TOperationPoolTreeRuntimeParameters
    : public NYTree::TYsonStruct
{
    std::optional<double> Weight;
    TPoolName Pool;
    TJobResourcesConfigPtr ResourceLimits;

    // Can only be enabled by an administrator.
    bool EnableDetailedLogs;

    // Cannot be specified by user.
    bool Tentative;
    bool Probing;
    bool Offloading;

    REGISTER_YSON_STRUCT(TOperationPoolTreeRuntimeParameters);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TOperationPoolTreeRuntimeParameters)

////////////////////////////////////////////////////////////////////////////////

struct TOperationJobShellRuntimeParameters
    : public NYTree::TYsonStruct
{
    std::vector<std::string> Owners;

    REGISTER_YSON_STRUCT(TOperationJobShellRuntimeParameters);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TOperationJobShellRuntimeParameters)

////////////////////////////////////////////////////////////////////////////////

struct TOperationRuntimeParameters
    : public TRefCounted
{
    // Keep the stuff below synchronized with Serialize/Deserialize functions.
    // Heavy parameters may be serialized separately, check SerializeHeavyRuntimeParameters function.

    // COMPAT(levysotsky): We need to support both |Owners| and |Acl|
    // to be able to revive old operations.
    std::vector<std::string> Owners;
    NSecurityClient::TSerializableAccessControlList Acl;
    std::optional<std::string> AcoName;
    TJobShellOptionsMap OptionsPerJobShell;
    THashMap<std::string, TOperationPoolTreeRuntimeParametersPtr> SchedulingOptionsPerPoolTree;
    TBooleanFormula SchedulingTagFilter;
    NYTree::IMapNodePtr Annotations;
    std::string ControllerAgentTag;

    // Erased trees of operation, should be used only for information purposes.
    std::vector<std::string> ErasedTrees;
};

void SerializeHeavyRuntimeParameters(NYTree::TFluentMap fluent, const TOperationRuntimeParameters& parameters);
void Serialize(const TOperationRuntimeParameters& parameters, NYson::IYsonConsumer* consumer, bool serializeHeavy = true);
void Serialize(const TOperationRuntimeParametersPtr& parameters, NYson::IYsonConsumer* consumer, bool serializeHeavy = true);
void Deserialize(TOperationRuntimeParameters& parameters, NYTree::INodePtr node);
void Deserialize(TOperationRuntimeParameters& parameters, NYson::TYsonPullParserCursor* cursor);

DEFINE_REFCOUNTED_TYPE(TOperationRuntimeParameters)

////////////////////////////////////////////////////////////////////////////////

struct TOperationPoolTreeRuntimeParametersUpdate
    : public NYTree::TYsonStruct
{
    std::optional<double> Weight;
    std::optional<std::string> Pool;
    TJobResourcesConfigPtr ResourceLimits;
    // Can only be set by an administrator.
    std::optional<bool> EnableDetailedLogs;

    REGISTER_YSON_STRUCT(TOperationPoolTreeRuntimeParametersUpdate);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TOperationPoolTreeRuntimeParametersUpdate)

////////////////////////////////////////////////////////////////////////////////

struct TOperationRuntimeParametersUpdate
    : public NYTree::TYsonStruct
{
    std::optional<double> Weight;
    std::optional<std::string> Pool;
    std::optional<NSecurityClient::TSerializableAccessControlList> Acl;
    std::optional<std::string> AcoName;
    THashMap<std::string, TOperationPoolTreeRuntimeParametersUpdatePtr> SchedulingOptionsPerPoolTree;
    std::optional<TBooleanFormula> SchedulingTagFilter;
    TJobShellOptionsUpdateMap OptionsPerJobShell;
    std::optional<NYTree::IMapNodePtr> Annotations;
    std::optional<std::string> ControllerAgentTag;

    bool ContainsPool() const;

    bool IsAllowedForPoolManagers() const;

    //! |std::nullopt| denotes all pool trees.
    std::optional<THashSet<std::string>> ComputePoolTreeIdsForPermissionValidation() const;

    NYTree::EPermissionSet GetRequiredPermissions() const;

    REGISTER_YSON_STRUCT(TOperationRuntimeParametersUpdate);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TOperationRuntimeParametersUpdate)

//! Return new pool tree runtime parameters applying |update| to |origin|.
//! |origin| can be |nullptr|, in this case an attempt
//! to create a new parameters object from |update| will be taken.
//! |origin| object is not changed.
TOperationPoolTreeRuntimeParametersPtr UpdatePoolTreeRuntimeParameters(
    const TOperationPoolTreeRuntimeParametersPtr& origin,
    const TOperationPoolTreeRuntimeParametersUpdatePtr& update);

////////////////////////////////////////////////////////////////////////////////

struct TSchedulerConnectionConfig
    : public NRpc::TRetryingChannelConfig
{
    //! Timeout for RPC requests to schedulers.
    TDuration RpcTimeout;
    //! Timeout for acknowledgements for all RPC requests to schedulers.
    TDuration RpcAcknowledgementTimeout;

    REGISTER_YSON_STRUCT(TSchedulerConnectionConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSchedulerConnectionConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobCpuMonitorConfig
    : public NYTree::TYsonStruct
{
    bool EnableCpuReclaim;

    TDuration StartDelay;
    TDuration CheckPeriod;

    double SmoothingFactor;

    double RelativeUpperBound;
    double RelativeLowerBound;

    double IncreaseCoefficient;
    double DecreaseCoefficient;

    int VoteWindowSize;
    int VoteDecisionThreshold;

    double MinCpuLimit;

    REGISTER_YSON_STRUCT(TJobCpuMonitorConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobCpuMonitorConfig)

////////////////////////////////////////////////////////////////////////////////

void ToProto(
    NProto::TQueryFilterOptions* protoQueryFilterOptions,
    const TInputQueryFilterOptions& queryFilterOptions);

void FromProto(
    TInputQueryFilterOptions* queryFilterOptions,
    const NProto::TQueryFilterOptions& protoQueryFilterOptions);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NScheduler
