#pragma once

#include "public.h"
#include "private.h"

#include <yt/yt/server/scheduler/common/helpers.h>
#include <yt/yt/server/scheduler/common/public.h>
#include <yt/yt/server/scheduler/common/structs.h>

#include <yt/yt/server/lib/scheduler/event_log.h>
#include <yt/yt/server/lib/scheduler/job_metrics.h>
#include <yt/yt/server/lib/scheduler/resource_metering.h>
#include <yt/yt/server/lib/scheduler/structs.h>

#include <yt/yt_proto/yt/client/node_tracker_client/proto/node.pb.h>

#include <yt/yt/ytlib/scheduler/job_resources_with_quota.h>
#include <yt/yt/ytlib/scheduler/job_resources_helpers.h>

#include <yt/yt/ytlib/security_client/public.h>

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/core/actions/signal.h>

#include <yt/yt/core/yson/public.h>

#include <yt/yt/core/ytree/permission.h>

namespace NYT::NScheduler::NStrategy {

////////////////////////////////////////////////////////////////////////////////

struct IStrategyHost
    : public virtual IEventLogHost
{
    virtual ~IStrategyHost() = default;

    virtual IInvokerPtr GetControlInvoker(EControlQueue queue) const = 0;
    virtual IInvokerPtr GetFairShareLoggingInvoker() const = 0;
    virtual IInvokerPtr GetFairShareProfilingInvoker() const = 0;
    virtual IInvokerPtr GetFairShareUpdateInvoker() const = 0;
    virtual IInvokerPtr GetBackgroundInvoker() const = 0;
    virtual IInvokerPtr GetOrchidWorkerInvoker() const = 0;

    virtual NEventLog::TFluentLogEvent LogFairShareEventFluently(TInstant now) = 0;
    virtual NEventLog::TFluentLogEvent LogAccumulatedUsageEventFluently(TInstant now) = 0;

    virtual void Disconnect(const TError& error) = 0;

    virtual TJobResources GetResourceLimits(const TSchedulingTagFilter& filter) const = 0;
    virtual TJobResources GetResourceUsage(const TSchedulingTagFilter& filter) const = 0;

    // TODO(eshcherbin): Add interface for node manager to be used by strategy.
    virtual const std::vector<IInvokerPtr>& GetNodeShardInvokers() const = 0;
    virtual int GetNodeShardId(NNodeTrackerClient::TNodeId nodeId) const = 0;
    virtual void AbortAllocationsAtNode(NNodeTrackerClient::TNodeId nodeId, EAbortReason reason) = 0;

    virtual NObjectClient::TCellTag GetPrimaryMasterCellTag() const = 0;

    virtual std::string FormatResources(const TJobResourcesWithQuota& resources) const = 0;
    virtual void SerializeResources(const TJobResourcesWithQuota& resources, NYson::IYsonConsumer* consumer) const = 0;
    virtual void SerializeDiskQuota(const TDiskQuota& diskQuota, NYson::IYsonConsumer* consumer) const = 0;

    virtual std::optional<int> FindMediumIndexByName(const std::string& mediumName) const = 0;
    virtual const std::string& GetMediumNameByIndex(int mediumIndex) const = 0;

    virtual TInstant GetConnectionTime() const = 0;

    virtual void MarkOperationAsRunningInStrategy(TOperationId operationId) = 0;
    virtual void AbortOperation(TOperationId operationId, const TError& error) = 0;
    virtual void FlushOperationNode(TOperationId operationId) = 0;

    virtual TMemoryDistribution GetExecNodeMemoryDistribution(const TSchedulingTagFilter& filter) const = 0;

    virtual void ValidatePoolPermission(
        const std::string& treeId,
        TGuid poolObjectId,
        const std::string& poolName,
        const std::string& user,
        NYTree::EPermission permission) const = 0;

    virtual void SetSchedulerAlert(
        ESchedulerAlertType alertType,
        const TError& alert) = 0;

    virtual TFuture<void> SetOperationAlert(
        TOperationId operationId,
        EOperationAlertType alertType,
        const TError& alert,
        std::optional<TDuration> timeout = std::nullopt) = 0;

    virtual void LogResourceMetering(
        const TMeteringKey& key,
        const TMeteringStatistics& statistics,
        const THashMap<std::string, std::string>& otherTags,
        TInstant connectionTime,
        TInstant previousLogTime,
        TInstant currentTime) = 0;
    virtual int GetDefaultAbcId() const = 0;

    virtual void InvokeStoringStrategyState(TPersistentStrategyStatePtr strategyState) = 0;

    virtual TFuture<void> UpdateLastMeteringLogTime(TInstant time) = 0;

    virtual const THashMap<std::string, std::string>& GetUserDefaultParentPoolMap() const = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TAllocationUpdate
{
    NNodeTrackerClient::TNodeId NodeId;
    TOperationId OperationId;
    TAllocationId AllocationId;
    std::string TreeId;
    // Engaged when the allocation's resource usage changed (EAllocationUpdateStatus::Running);
    // nullopt for preemptible-progress-reset-only or finish updates.
    std::optional<TJobResources> AllocationResources;
    // It is used to determine whether the allocation should be aborted if the operation is running in a module-aware scheduling segment.
    std::optional<std::string> AllocationDataCenter;
    std::optional<std::string> AllocationInfinibandCluster;

    bool Finished = false;

    // Is non-empty if preemptible progress has been reset.
    std::optional<TInstant> PreemptibleProgressStartTime;

    // Controller epoch of the operation at the moment the update was produced. An update produced
    // before a revival must never be replayed after it.
    TControllerEpoch ControllerEpoch = InvalidControllerEpoch;

    // Time |AllocationResources| was written.
    TCpuInstant ResourcesUpdateTime = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TRefCountedAllocationPreemptionStatusMapPerOperation
    : public TRefCounted
    , public TAllocationPreemptionStatusMapPerOperation
{ };

DEFINE_REFCOUNTED_TYPE(TRefCountedAllocationPreemptionStatusMapPerOperation)

struct TCachedAllocationPreemptionStatuses
{
    TRefCountedAllocationPreemptionStatusMapPerOperationPtr Value;
    TInstant UpdateTime;
};

////////////////////////////////////////////////////////////////////////////////

struct INodeHeartbeatStrategyProxy
    : public virtual TRefCounted
{
    //! Processes running allocations and schedules new allocations.
    virtual TFuture<void> ProcessSchedulingHeartbeat(
        const NPolicy::ISchedulingHeartbeatContextPtr& schedulingHeartbeatContext,
        bool skipScheduleAllocations) = 0;

    virtual int GetSchedulingHeartbeatComplexity() const = 0;

    virtual NLogging::TLoggingTagList BuildSchedulingAttributeTags(
        const NPolicy::ISchedulingHeartbeatContextPtr& schedulingHeartbeatContext) const = 0;

    virtual NLogging::TLoggingTagList BuildSchedulingAttributeTagsForOngoingAllocations(
        const std::vector<TAllocationPtr>& allocations,
        TInstant now) const = 0;

    virtual TMatchingTreeCookie GetMatchingTreeCookie() const = 0;

    virtual bool HasMatchingTree() const = 0;

    virtual std::optional<std::string> GetMaybeTreeId() const = 0;

    virtual TJobResources GetMinSpareResourcesForScheduling() const = 0;
};

DEFINE_REFCOUNTED_TYPE(INodeHeartbeatStrategyProxy)

////////////////////////////////////////////////////////////////////////////////

struct IStrategy
    : public virtual TRefCounted
{
    //! Create proxy for handling node heartbeat.
    virtual INodeHeartbeatStrategyProxyPtr CreateNodeHeartbeatStrategyProxy(
        NNodeTrackerClient::TNodeId nodeId,
        const std::string& address,
        const TBooleanFormulaTags& tags,
        TMatchingTreeCookie cookie) const = 0;

    //! Notify strategy about allocation updates. Synchronous: returns after all updates have been applied
    //! (or postponed/sentenced to abort).
    virtual void ProcessAllocationUpdates(
        const std::vector<TAllocationUpdate>& allocationUpdates,
        THashSet<TAllocationId>* allocationsToPostpone,
        THashMap<TAllocationId, EAbortReason>* allocationsToAbort) = 0;

    //! Save some strategy-specific attributes from handshake result.
    virtual void OnMasterHandshake(const TMasterHandshakeResult& result) = 0;

    //! Starts periodic updates and logging.
    virtual void OnMasterConnected() = 0;

    //! Stops all activities, resets all state.
    virtual void OnMasterDisconnected() = 0;

    //! Registers or updates a node.
    virtual TFuture<void> RegisterOrUpdateNode(
        NNodeTrackerClient::TNodeId nodeId,
        const std::string& nodeAddress,
        const TBooleanFormulaTags& tags) = 0;

    //! Unregisters node.
    virtual void UnregisterNode(
        NNodeTrackerClient::TNodeId nodeId,
        const std::string& nodeAddress) = 0;

    //! Validates that operation can be started.
    /*!
     *  In particular, the following checks are performed:
     *  1) Limits for the number of concurrent operations are validated.
     *  2) Pool permissions are validated.
     */
    virtual TFuture<void> ValidateOperationStart(const IOperation* operation) = 0;

    //! Returns limit validation errors for each pool specified in #runtimeParameters
    /*!
     *  Checks limits for the number of concurrent operations.
     *  For each tree with limit violations returns corresponding error.
     *
     *  The implementation must be synchronous.
     */
    virtual THashMap<std::string, TError> GetPoolLimitViolations(
        const IOperation* operation,
        const TOperationRuntimeParametersPtr& runtimeParameters) = 0;

    //! Register operation in strategy.
    /*!
     *  The implementation must throw no exceptions.
     */
    virtual void RegisterOperation(
        IOperationPtr operation,
        std::vector<std::string>* unknownTreeIds,
        TPoolTreeControllerSettingsMap* poolTreeControllerSettingsMap) = 0;

    //! Disable operation. Remove all operation allocations from tree.
    /*!
     *  The implementation must throw no exceptions.
     */
    virtual void DisableOperation(IOperation* operation) = 0;

    //! Must be called for a registered operation after it is materialized.
    virtual void EnableOperation(IOperation* operation) = 0;

    //! Unregister operation in strategy.
    /*!
     *  The implementation must throw no exceptions.
     */
    virtual void UnregisterOperation(const IOperationPtr& operation) = 0;

    virtual void UnregisterOperationFromTree(TOperationId operationId, const std::string& treeId) = 0;

    //! Register allocations that are already created somewhere outside strategy.
    virtual void RegisterAllocationsFromRevivedOperation(TOperationId operationId, const std::vector<TAllocationPtr>& allocation) = 0;

    //! Error results in operation's failure.
    virtual TError OnOperationMaterialized(
        TOperationId operationId,
        bool scheduleInSingleTree,
        const TCompositeNeededResources& neededResources,
        bool revivedFromSnapshot,
        std::vector<std::string>* treeIdsToErase) = 0;

    virtual void ApplyJobMetricsDelta(TOperationIdToOperationJobMetrics operationIdToOperationJobMetrics) = 0;

    virtual void UpdatePoolTrees(const NYson::TYsonString& poolTreesYson) = 0;

    virtual TError UpdateUserToDefaultPoolMap(const THashMap<std::string, std::string>& userToDefaultPoolMap) = 0;

    //! Initializes persistent strategy state.
    virtual void InitPersistentState(const TPersistentStrategyStatePtr& persistentStrategyState) = 0;

    virtual void ApplyOperationRuntimeParameters(IOperation* operation) = 0;

    virtual TFuture<void> ValidateOperationRuntimeParameters(
        IOperation* operation,
        const TOperationRuntimeParametersPtr& runtimeParameters,
        bool validatePools) = 0;

    virtual TFuture<void> ValidateOperationPoolPermissions(
        const IOperation* operation,
        const std::string& user,
        NYTree::EPermissionSet permissions,
        const TPoolPermissionValidationFilter& filter) = 0;

    virtual void ValidatePoolLimitsOnPoolChange(
        IOperation* operation,
        const TOperationRuntimeParametersPtr& runtimeParameters) = 0;

    virtual void InitOperationRuntimeParameters(
        const TOperationRuntimeParametersPtr& runtimeParameters,
        const TOperationSpecBasePtr& spec,
        const std::string& user,
        EOperationType operationType,
        TOperationId operationId) = 0;

    //! Apply |update| to |origin|, changing |origin|.
    //! NOTE: |origin| can not be |nullptr|.
    virtual void UpdateRuntimeParameters(
        const TOperationRuntimeParametersPtr& origin,
        const TOperationRuntimeParametersUpdatePtr& update,
        const std::string& user) = 0;

    //! Updates current config used by strategy.
    virtual void UpdateConfig(const TStrategyConfigPtr& config) = 0;

    //! Builds a YSON map fragment with strategy specific information about operation
    //! that used for event log.
    virtual void BuildOperationInfoForEventLog(
        const IOperation* operation,
        NYTree::TFluentMap fluent) = 0;

    //! Builds a YSON structure reflecting operation's progress.
    //! This progress is periodically pushed into Cypress and is also displayed via Orchid.
    virtual void BuildOperationProgress(
        TOperationId operationId,
        NYTree::TFluentMap fluent) = 0;

    //! Similar to #BuildOperationProgress but constructs a reduced version to be used by UI.
    virtual void BuildBriefOperationProgress(
        TOperationId operationId,
        NYTree::TFluentMap fluent) = 0;

    //! Builds a YSON structure reflecting the state of the scheduler to be displayed in Orchid.
    virtual void BuildOrchid(NYTree::TFluentMap fluent) = 0;

    virtual NYTree::IYPathServicePtr GetOrchidService() = 0;

    virtual std::vector<std::pair<TOperationId, TError>> GetStuckOperations() = 0;

    virtual void ScanPendingOperations() = 0;

    virtual TFuture<void> GetFullFairShareUpdateFinished() = 0;

    virtual TJobResourcesByTagFilter GetResourceLimitsByTagFilter() = 0;

    //! These methods are used for diagnostics.
    virtual void BuildSchedulingAttributesForNode(
        NNodeTrackerClient::TNodeId nodeId,
        const std::string& nodeAddress,
        const TBooleanFormulaTags& nodeTags,
        NYTree::TFluentMap fluent) const = 0;

    //! These methods are used for event logging.
    virtual std::optional<std::string> GetMaybeTreeIdForNode(NNodeTrackerClient::TNodeId nodeId) const = 0;

    //! These OnFairShare*At methods used for testing purposes in simulator.
    //! Called periodically to collect the metrics of tree elements.
    virtual void OnFairShareProfilingAt(TInstant now) = 0;

    //! Called periodically to build new tree snapshots.
    virtual void OnFairShareUpdateAt(TInstant now) = 0;

    //! Called periodically to log scheduling tree state.
    virtual void OnFairShareLoggingAt(TInstant now) = 0;

    //! Called periodically to log essential for simulator tree state.
    virtual void OnFairShareEssentialLoggingAt(TInstant now) = 0;
};

DEFINE_REFCOUNTED_TYPE(IStrategy)

////////////////////////////////////////////////////////////////////////////////

IStrategyPtr CreateStrategy(
    TStrategyConfigPtr config,
    IStrategyHost* host,
    std::vector<IInvokerPtr> feasibleInvokers);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NScheduler::NStrategy
