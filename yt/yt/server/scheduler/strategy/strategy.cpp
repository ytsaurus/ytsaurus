#include "strategy.h"

#include "public.h"
#include "private.h"
#include "helpers.h"
#include "pool_tree.h"
#include "pool_tree_snapshot.h"
#include "persistent_state.h"
#include "operation.h"
#include "operation_state.h"
#include "operation_controller.h"

#include <yt/yt/server/lib/scheduler/helpers.h>
#include <yt/yt/server/scheduler/common/allocation.h>

#include <yt/yt/server/lib/scheduler/config.h>
#include <yt/yt/server/lib/scheduler/resource_metering.h>

#include <yt/yt/ytlib/scheduler/job_resources_helpers.h>
#include <yt/yt/ytlib/scheduler/helpers.h>

#include <yt/yt/client/security_client/acl.h>

#include <yt/yt/library/numeric/algorithm_helpers.h>

#include <yt/yt/core/concurrency/async_rw_lock.h>
#include <yt/yt/core/concurrency/context_switch.h>
#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/service_combiner.h>
#include <yt/yt/core/ytree/virtual.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

#include <library/cpp/yt/string/string.h>
#include <library/cpp/yt/string/string_builder.h>

#include <library/cpp/yt/system/atomic_object.h>

namespace NYT::NScheduler::NStrategy {

using namespace NConcurrency;
using namespace NNodeTrackerClient;
using namespace NObjectClient;
using namespace NYson;
using namespace NYTree;
using namespace NProfiling;
using namespace NControllerAgent;
using namespace NSecurityClient;

////////////////////////////////////////////////////////////////////////////////

class TStrategy
    : public IStrategy
    , public IPoolTreeHost
{
public:
    TStrategy(
        TStrategyConfigPtr config,
        IStrategyHost* host,
        std::vector<IInvokerPtr> feasibleInvokers)
        : Config_(std::move(config))
        , AtomicConfig_(Config_)
        , Host_(host)
        , FeasibleInvokers_(std::move(feasibleInvokers))
        , Logger(StrategyLogger())
    {
        // TODO(eshcherbin): Use BIND_NO_PROPAGATE for all periodic executors.
        FairShareProfilingExecutor_ = New<TPeriodicExecutor>(
            Host_->GetFairShareProfilingInvoker(),
            BIND(&TStrategy::OnFairShareProfiling, MakeWeak(this)),
            Config_->FairShareProfilingPeriod);

        FairShareUpdateExecutor_ = New<TPeriodicExecutor>(
            Host_->GetControlInvoker(EControlQueue::Strategy),
            BIND(&TStrategy::OnFairShareUpdate, MakeWeak(this)),
            Config_->FairShareUpdatePeriod);

        FairShareLoggingExecutor_ = New<TPeriodicExecutor>(
            Host_->GetFairShareLoggingInvoker(),
            BIND(&TStrategy::OnFairShareLogging, MakeWeak(this)),
            Config_->FairShareLogPeriod);

        AccumulatedResourceDistributionLoggingExecutor_ = New<TPeriodicExecutor>(
            Host_->GetFairShareLoggingInvoker(),
            BIND(&TStrategy::OnLogAccumulatedResourceDistribution, MakeWeak(this)),
            Config_->AccumulatedResourceDistributionLogPeriod);

        GroupedNeededResourcesUpdateExecutor_ = New<TPeriodicExecutor>(
            Host_->GetControlInvoker(EControlQueue::Strategy),
            BIND(&TStrategy::OnGroupedNeededResourcesUpdate, MakeWeak(this)),
            Config_->MinNeededResourcesUpdatePeriod);

        ResourceMeteringExecutor_ = New<TPeriodicExecutor>(
            Host_->GetControlInvoker(EControlQueue::Metering),
            BIND(&TStrategy::OnBuildResourceMetering, MakeWeak(this)),
            Config_->ResourceMeteringPeriod);

        ResourceUsageUpdateExecutor_ = New<TPeriodicExecutor>(
            Host_->GetFairShareUpdateInvoker(),
            BIND(&TStrategy::OnUpdateResourceUsages, MakeWeak(this)),
            Config_->ResourceUsageSnapshotUpdatePeriod);

        SchedulerTreeAlertsUpdateExecutor_ = New<TPeriodicExecutor>(
            Host_->GetControlInvoker(EControlQueue::CommonPeriodicActivity),
            BIND(&TStrategy::UpdateSchedulerTreeAlerts, MakeWeak(this)),
            Config_->SchedulerTreeAlertsUpdatePeriod);

        EphemeralPoolNameRegex_.emplace(Config_->EphemeralPoolNameRegex);
    }

    void OnUpdateResourceUsages()
    {
        auto snapshot = TreeSetSnapshot_.Acquire();
        if (!snapshot) {
            return;
        }
        for (const auto& tree : snapshot->Trees()) {
            tree->UpdateResourceUsages();
        }
    }

    void OnMasterHandshake(const TMasterHandshakeResult& result) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        LastMeteringStatisticsUpdateTime_ = result.LastMeteringLogTime;
        ConnectionTime_ = TInstant::Now();
    }

    void OnMasterConnected() override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        Connected_ = true;

        FairShareProfilingExecutor_->Start();
        FairShareUpdateExecutor_->Start();
        FairShareLoggingExecutor_->Start();
        AccumulatedResourceDistributionLoggingExecutor_->Start();
        GroupedNeededResourcesUpdateExecutor_->Start();
        ResourceMeteringExecutor_->Start();
        ResourceUsageUpdateExecutor_->Start();
        SchedulerTreeAlertsUpdateExecutor_->Start();
    }

    void OnMasterDisconnected() override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        Connected_ = false;

        YT_UNUSED_FUTURE(FairShareProfilingExecutor_->Stop());
        YT_UNUSED_FUTURE(FairShareUpdateExecutor_->Stop());
        YT_UNUSED_FUTURE(YT_UNUSED_FUTURE(FairShareLoggingExecutor_->Stop()));
        YT_UNUSED_FUTURE(AccumulatedResourceDistributionLoggingExecutor_->Stop());
        YT_UNUSED_FUTURE(GroupedNeededResourcesUpdateExecutor_->Stop());
        YT_UNUSED_FUTURE(ResourceMeteringExecutor_->Stop());
        YT_UNUSED_FUTURE(ResourceUsageUpdateExecutor_->Stop());
        YT_UNUSED_FUTURE(SchedulerTreeAlertsUpdateExecutor_->Stop());

        OperationIdToOperationState_.clear();
        TreeSetSnapshot_.Reset();
        IdToTree_.clear();
        Initialized_ = false;
        DefaultTreeId_.reset();
        NodeIdToDescriptor_.clear();
        NodeAddresses_.clear();
        NodeIdsPerTree_.clear();
        NodeIdsWithoutTree_.clear();
        LastPoolTreesYson_ = {};
        LastTemplatePoolTreeConfigMapYson_ = {};
        TreeAlerts_ = {};
    }

    void OnFairShareProfiling()
    {
        OnFairShareProfilingAt(TInstant::Now());
    }

    void OnFairShareUpdate()
    {
        OnFairShareUpdateAt(TInstant::Now());
    }

    void OnGroupedNeededResourcesUpdate()
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        YT_TLOG_INFO("Starting min needed allocation resources update");

        for (const auto& [operationId, state] : OperationIdToOperationState_) {
            auto maybeUnschedulableReason = state->GetHost()->CheckUnschedulable();
            if (!maybeUnschedulableReason || maybeUnschedulableReason == EUnschedulableReason::NoPendingAllocations) {
                state->GetController()->UpdateGroupedNeededResources();
            }
        }

        YT_TLOG_INFO("Min needed allocation resources successfully updated");
    }

    void OnFairShareLogging()
    {
        OnFairShareLoggingAt(TInstant::Now());
    }

    void OnLogAccumulatedResourceDistribution()
    {
        YT_ASSERT_INVOKER_AFFINITY(Host_->GetFairShareLoggingInvoker());

        TForbidContextSwitchGuard contextSwitchGuard;

        auto snapshot = TreeSetSnapshot_.Acquire();
        if (!snapshot) {
            return;
        }
        for (const auto& tree : snapshot->Trees()) {
            tree->LogAccumulatedResourceDistribution();
        }
    }

    INodeHeartbeatStrategyProxyPtr CreateNodeHeartbeatStrategyProxy(
        TNodeId nodeId,
        const std::string& address,
        const TBooleanFormulaTags& tags,
        TMatchingTreeCookie cookie) const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto [tree, newCookie] = FindTreeForNodeWithCookie(address, tags, cookie);
        return New<TNodeHeartbeatStrategyProxy>(nodeId, AtomicConfig_.Acquire(), tree, newCookie);
    }

    void RegisterOperation(
        IOperationPtr operation,
        std::vector<std::string>* unknownTreeIds,
        TPoolTreeControllerSettingsMap* poolTreeControllerSettingsMap) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        YT_VERIFY(unknownTreeIds->empty());

        auto treeIdToPoolNameMap = GetOperationPools(operation->GetRuntimeParameters());
        for (const auto& [treeId, _] : treeIdToPoolNameMap) {
            if (!FindTree(treeId)) {
                unknownTreeIds->push_back(treeId);
            }
        }
        for (const auto& treeId : *unknownTreeIds) {
            treeIdToPoolNameMap.erase(treeId);
        }
        auto state = New<TStrategyOperationState>(operation, Config_, Host_->GetNodeShardInvokers());
        state->TreeIdToPoolNameMap() = std::move(treeIdToPoolNameMap);

        YT_VERIFY(OperationIdToOperationState_.insert(
            std::pair(operation->GetId(), state)).second);

        auto runtimeParameters = operation->GetRuntimeParameters();
        for (const auto& [treeId, poolName] : state->TreeIdToPoolNameMap()) {
            const auto& treeParams = GetOrCrash(runtimeParameters->SchedulingOptionsPerPoolTree, treeId);
            auto tree = GetTree(treeId);

            auto registrationResult = tree->RegisterOperation(
                state,
                operation->GetStrategySpecForTree(treeId),
                treeParams,
                operation->GetOperationOptions());

            poolTreeControllerSettingsMap->emplace(
                treeId,
                TPoolTreeControllerSettings{
                    .SchedulingTagFilter = tree->GetNodeTagFilter(),
                    .Tentative = GetSchedulingOptionsPerPoolTree(state->GetHost(), treeId)->Tentative,
                    .Probing = GetSchedulingOptionsPerPoolTree(state->GetHost(), treeId)->Probing,
                    .Offloading = GetSchedulingOptionsPerPoolTree(state->GetHost(), treeId)->Offloading,
                    .MainResource = tree->GetConfig()->MainResource,
                    .AllowIdleCpuPolicy = registrationResult.AllowIdleCpuPolicy,
                });
        }
    }

    void UnregisterOperation(const IOperationPtr& operation) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        const auto& state = GetOperationState(operation->GetId());
        for (const auto& [treeId, poolName] : state->TreeIdToPoolNameMap()) {
            DoUnregisterOperationFromTree(state, treeId);
        }

        EraseOrCrash(OperationIdToOperationState_, operation->GetId());
    }

    void UnregisterOperationFromTree(TOperationId operationId, const std::string& treeId) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        const auto& state = GetOperationState(operationId);

        YT_VERIFY(state->TreeIdToPoolNameMap().contains(treeId));

        DoUnregisterOperationFromTree(state, treeId);

        EraseOrCrash(state->TreeIdToPoolNameMap(), treeId);

        YT_TLOG_INFO("Operation removed from a tree")
            .With("OperationId", operationId)
            .With("TreeId", treeId);
    }

    void DoUnregisterOperationFromTree(const TStrategyOperationStatePtr& operationState, const std::string& treeId)
    {
        auto tree = GetTree(treeId);
        tree->UnregisterOperation(operationState);
        tree->ProcessActivatableOperations();
    }

    void DisableOperation(IOperation* operation) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        auto operationId = operation->GetId();
        const auto& state = GetOperationState(operationId);
        for (const auto& [treeId, poolName] : state->TreeIdToPoolNameMap()) {
            if (auto tree = GetTree(treeId);
                tree->HasOperation(operationId))
            {
                tree->DisableOperation(state);
            }
        }
        state->SetEnabled(false);
    }

    void UpdatePoolTrees(const TYsonString& poolTreesYson) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        if (poolTreesYson == LastPoolTreesYson_ && ConvertToYsonString(Config_->TemplatePoolTreeConfigMap) == LastTemplatePoolTreeConfigMapYson_) {
            YT_TLOG_INFO("Pool trees and pools are not changed, skipping update");
            return;
        }

        LastPoolTreesYson_ = {};
        LastTemplatePoolTreeConfigMapYson_ = {};

        auto templatePoolTreeConfigMap = Config_->TemplatePoolTreeConfigMap;

        INodePtr poolTreesNode;
        try {
            auto future =
                BIND([&] {
                    return ConvertToNode(poolTreesYson);
                })
                .AsyncVia(Host_->GetBackgroundInvoker())
                .Run();
            poolTreesNode = WaitFor(future)
                .ValueOrThrow();
        } catch (const std::exception& ex) {
            auto error = TError(NScheduler::EErrorCode::WatcherHandlerFailed, "Error parsing pool trees")
                .With(ex);
            THROW_ERROR(error);
        }

        std::vector<TOperationId> orphanedOperationIds;
        std::vector<TOperationId> changedOperationIds;
        TError error;
        {
            // No context switches allowed during pool trees update.
            TForbidContextSwitchGuard contextSwitchGuard;

            YT_TLOG_INFO("Updating pool trees");

            if (poolTreesNode->GetType() != NYTree::ENodeType::Map) {
                THROW_ERROR_EXCEPTION(NScheduler::EErrorCode::WatcherHandlerFailed, "Pool trees node has invalid type")
                    .With("expected_type", NYTree::ENodeType::Map)
                    .With("actual_type", poolTreesNode->GetType());
            }

            auto poolsMap = poolTreesNode->AsMap();

            std::vector<TError> errors;

            // Collect trees to add and remove.
            THashSet<std::string> treeIdsToAdd;
            THashSet<std::string> treeIdsToRemove;
            THashSet<std::string> treeIdsWithChangedFilter;
            THashMap<std::string, TSchedulingTagFilter> treeIdToFilter;
            CollectTreeChanges(poolsMap, &treeIdsToAdd, &treeIdsToRemove, &treeIdsWithChangedFilter, &treeIdToFilter);

            YT_TLOG_INFO("Pool trees collected to update")
                .With("TreeIdsToAdd", treeIdsToAdd)
                .With("TreeIdsToRemove", treeIdsToRemove)
                .With("TreeIdsWithChangedFilter", treeIdsWithChangedFilter);

            // Populate trees map. New trees are not added to global map yet.
            auto idToTree = ConstructUpdatedTreeMap(
                poolsMap,
                treeIdsToAdd,
                treeIdsToRemove,
                templatePoolTreeConfigMap,
                &errors);

            // Check default tree pointer. It should point to some valid tree,
            // otherwise pool trees are not updated.
            auto defaultTreeId = poolsMap->Attributes().Find<std::string>(DefaultTreeAttributeName);

            if (defaultTreeId && idToTree.find(*defaultTreeId) == idToTree.end()) {
                errors.push_back(TError("Default tree is missing"));
                THROW_ERROR_EXCEPTION(NScheduler::EErrorCode::WatcherHandlerFailed, "Error updating pool trees")
                    .With(std::move(errors));
            }

            // Check that after adding or removing trees each node will belong exactly to one tree.
            // Check is skipped if trees configuration did not change.
            bool shouldCheckConfiguration = !treeIdsToAdd.empty() || !treeIdsToRemove.empty() || !treeIdsWithChangedFilter.empty();

            if (shouldCheckConfiguration && !CheckTreesConfiguration(treeIdToFilter, &errors)) {
                THROW_ERROR_EXCEPTION(NScheduler::EErrorCode::WatcherHandlerFailed, "Error updating pool trees")
                    .With(std::move(errors));
            }

            // Update configs and pools structure of all trees.
            // NB: It updates already existing trees inplace.
            std::vector<std::string> updatedTreeIds;
            UpdateTreesConfigs(
                poolsMap,
                idToTree,
                templatePoolTreeConfigMap,
                &errors,
                &updatedTreeIds);

            // Update node at scheduler.
            UpdateNodesOnChangedTrees(idToTree, treeIdsToAdd, treeIdsToRemove);

            // Remove trees from operation states.
            RemoveTreesFromOperationStates(treeIdsToRemove, &orphanedOperationIds, &changedOperationIds);

            // Updating default fair-share tree and global tree map.
            DefaultTreeId_ = defaultTreeId;
            std::swap(IdToTree_, idToTree);

            // Setting alerts.
            if (!errors.empty()) {
                error = TError(NScheduler::EErrorCode::WatcherHandlerFailed, "Error updating pool trees")
                    .With(std::move(errors));
            } else {
                if (!updatedTreeIds.empty() || !treeIdsToRemove.empty() || !treeIdsToAdd.empty()) {
                    Host_->LogEventFluently(&SchedulerEventLogger(), ELogEventType::PoolsInfo)
                        .Item("pools").DoMapFor(IdToTree_, [&] (TFluentMap fluent, const auto& value) {
                            const auto& treeId = value.first;
                            const auto& tree = value.second;
                            fluent
                                .Item(treeId).Do(BIND(&IPoolTree::BuildStaticPoolsInformation, tree));
                        });
                }
                YT_TLOG_INFO("Pool trees updated");
            }
        }

        // Offload destroying pool trees node.
        Host_->GetBackgroundInvoker()->Invoke(BIND([poolTreesNode = std::move(poolTreesNode)] { }));

        // Invokes operation node flushes.
        FlushOperationNodes(changedOperationIds);

        // Perform abort of orphaned operations one by one.
        AbortOrphanedOperations(orphanedOperationIds);

        THROW_ERROR_EXCEPTION_IF_FAILED(error);

        LastPoolTreesYson_ = poolTreesYson;
        LastTemplatePoolTreeConfigMapYson_ = ConvertToYsonString(templatePoolTreeConfigMap);
    }

    TError UpdateUserToDefaultPoolMap(const THashMap<std::string, std::string>& userToDefaultPoolMap) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        std::vector<TError> errors;
        for (const auto& [_, tree] : IdToTree_) {
            auto error = tree->ValidateUserToDefaultPoolMap(userToDefaultPoolMap);
            if (!error.IsOK()) {
                errors.push_back(error);
            }
        }

        TError result;
        if (!errors.empty()) {
            result = TError("Error updating mapping from user to default parent pool")
                .With(std::move(errors));
        } else {
            for (const auto& [_, tree] : IdToTree_) {
                tree->ActualizeEphemeralPoolParents(userToDefaultPoolMap);
            }
        }

        Host_->SetSchedulerAlert(ESchedulerAlertType::UpdateUserToDefaultPoolMap, result);
        return result;
    }

    void BuildOperationProgress(TOperationId operationId, TFluentMap fluent) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        if (!FindOperationState(operationId)) {
            return;
        }

        DoBuildOperationProgress(&IPoolTree::BuildOperationProgress, operationId, fluent);
    }

    void BuildBriefOperationProgress(TOperationId operationId, TFluentMap fluent) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        if (!FindOperationState(operationId)) {
            return;
        }

        DoBuildOperationProgress(&IPoolTree::BuildBriefOperationProgress, operationId, fluent);
    }

    std::vector<std::pair<TOperationId, TError>> GetStuckOperations() override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        std::vector<std::pair<TOperationId, TError>> result;
        for (const auto& [operationId, operationState] : OperationIdToOperationState_) {
            if (operationState->TreeIdToPoolNameMap().empty()) {
                // This operation is orphaned and will be aborted.
                continue;
            }

            bool hasTreeWithProgress = false;
            TError operationError("Operation scheduling is stuck");

            for (const auto& [treeId, _] : operationState->TreeIdToPoolNameMap()) {
                auto error = GetTree(treeId)->CheckIsOperationStuck(operationId, Config_->OperationStuckCheck);
                if (error.IsOK()) {
                    hasTreeWithProgress = true;
                    break;
                } else {
                    operationError.MutableInnerErrors()->push_back(error);
                }
            }

            if (!hasTreeWithProgress) {
                result.emplace_back(operationId, operationError);
            }
        }
        return result;
    }

    void UpdateConfig(const TStrategyConfigPtr& config) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        Config_ = config;
        AtomicConfig_ = config;

        for (const auto& [treeId, tree] : IdToTree_) {
            tree->UpdateControllerConfig(Config_);
        }

        for (const auto& [operationId, operationState] : OperationIdToOperationState_) {
            operationState->UpdateConfig(Config_);
        }

        FairShareProfilingExecutor_->SetPeriod(Config_->FairShareProfilingPeriod);
        FairShareUpdateExecutor_->SetPeriod(Config_->FairShareUpdatePeriod);
        FairShareLoggingExecutor_->SetPeriod(Config_->FairShareLogPeriod);
        AccumulatedResourceDistributionLoggingExecutor_->SetPeriod(Config_->AccumulatedResourceDistributionLogPeriod);
        GroupedNeededResourcesUpdateExecutor_->SetPeriod(Config_->MinNeededResourcesUpdatePeriod);
        ResourceMeteringExecutor_->SetPeriod(Config_->ResourceMeteringPeriod);
        ResourceUsageUpdateExecutor_->SetPeriod(Config_->ResourceUsageSnapshotUpdatePeriod);
        SchedulerTreeAlertsUpdateExecutor_->SetPeriod(Config_->SchedulerTreeAlertsUpdatePeriod);

        EphemeralPoolNameRegex_.emplace(Config_->EphemeralPoolNameRegex);
        if (!EphemeralPoolNameRegex_->ok()) {
            THROW_ERROR_EXCEPTION("Bad ephemeral pool name regular expression provided in scheduler config")
                .With("regex", Config_->EphemeralPoolNameRegex);
        }
    }

    void BuildOperationInfoForEventLog(const IOperation* operation, TFluentMap fluent) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        const auto& operationState = GetOperationState(operation->GetId());
        const auto& pools = operationState->TreeIdToPoolNameMap();
        auto accumulatedResourceDistributionPerTree = ExtractAccumulatedResourceDistributionForLogging(operation->GetId());

        fluent
            .DoIf(DefaultTreeId_.operator bool(), [&] (TFluentMap fluent) {
                auto it = pools.find(*DefaultTreeId_);
                if (it != pools.end()) {
                    fluent
                        .Item("pool").Value(it->second.GetPool());
                }
            })
            .Item("scheduling_info_per_tree").DoMapFor(pools, [&] (TFluentMap fluent, const auto& pair) {
                const auto& [treeId, poolName] = pair;
                auto tree = GetTree(treeId);
                fluent
                    .Item(treeId).BeginMap()
                        .Do(std::bind(&IPoolTree::BuildOperationAttributes, tree, operation->GetId(), std::placeholders::_1))
                    .EndMap();
            })
            .Item("accumulated_resource_distribution_per_tree").Value(accumulatedResourceDistributionPerTree)
            .Item("accumulated_resource_usage_per_tree").DoMapFor(
                accumulatedResourceDistributionPerTree,
                [] (TFluentMap fluent, const std::pair<std::string, TAccumulatedResourceDistribution>& pair) {
                    const auto& [treeId, distribution] = pair;
                    fluent.Item(treeId).Value(distribution.Usage());
                });
    }

    void ApplyOperationRuntimeParameters(IOperation* operation) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        const auto state = GetOperationState(operation->GetId());
        const auto runtimeParameters = operation->GetRuntimeParameters();

        auto newPools = GetOperationPools(operation->GetRuntimeParameters());

        YT_VERIFY(newPools.size() == state->TreeIdToPoolNameMap().size());

        for (const auto& [treeId, oldPool] : state->TreeIdToPoolNameMap()) {
            const auto& newPool = GetOrCrash(newPools, treeId);
            auto tree = GetTree(treeId);
            if (oldPool.GetPool() != newPool.GetPool()) {
                tree->ChangeOperationPool(operation->GetId(), newPool, /*ensureRunning*/ true);
            }

            const auto& treeParams = GetOrCrash(runtimeParameters->SchedulingOptionsPerPoolTree, treeId);
            tree->UpdateOperationRuntimeParameters(operation->GetId(), TSchedulingTagFilter(runtimeParameters->SchedulingTagFilter), treeParams);
        }
        state->TreeIdToPoolNameMap() = newPools;
    }

    void InitOperationRuntimeParameters(
        const TOperationRuntimeParametersPtr& runtimeParameters,
        const TOperationSpecBasePtr& spec,
        const std::string& user,
        EOperationType operationType,
        TOperationId operationId) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        auto poolTrees = ParsePoolTrees(spec, operationType);
        for (const auto& poolTreeDescription : poolTrees) {
            auto treeParams = New<TOperationPoolTreeRuntimeParameters>();
            auto specIt = spec->SchedulingOptionsPerPoolTree.find(poolTreeDescription.Id);
            auto tree = GetTree(poolTreeDescription.Id);
            std::optional<std::string> poolFromSpec;
            if (specIt != spec->SchedulingOptionsPerPoolTree.end()) {
                treeParams->Weight = specIt->second->Weight ? specIt->second->Weight : spec->Weight;
                treeParams->ResourceLimits = specIt->second->ResourceLimits->IsNonTrivial() ? specIt->second->ResourceLimits : spec->ResourceLimits;
                poolFromSpec = specIt->second->Pool ? specIt->second->Pool : spec->Pool;
            } else {
                treeParams->Weight = spec->Weight;
                treeParams->ResourceLimits = spec->ResourceLimits;
                poolFromSpec = spec->Pool;
            }

            bool requirePoolExistence = spec->RequireSpecifiedPoolsExistence.value_or(Config_->RequireSpecifiedOperationPoolsExistence);
            if (requirePoolExistence && poolFromSpec && !poolTreeDescription.Tentative && !poolTreeDescription.Probing) {
                tree->EnsureOperationPoolExistence(poolFromSpec.value());
            }
            treeParams->Pool = tree->CreatePoolName(poolFromSpec, user);

            treeParams->Tentative = poolTreeDescription.Tentative;
            treeParams->Probing = poolTreeDescription.Probing;
            EmplaceOrCrash(runtimeParameters->SchedulingOptionsPerPoolTree, poolTreeDescription.Id, std::move(treeParams));
        }

        for (const auto& [treeId, options] : runtimeParameters->SchedulingOptionsPerPoolTree) {
            const auto& offloadingSettings = GetTree(treeId)->GetOffloadingSettingsFor(options->Pool.GetSpecifiedPoolName(), user);
            if (offloadingSettings.empty()) {
                continue;
            }
            if (!spec->SchedulingTagFilter.IsEmpty()) {
                YT_TLOG_DEBUG("Ignoring offloading since operation has scheduling tag filter")
                    .With("SchedulingTagFilter", spec->SchedulingTagFilter.GetFormula())
                    .With("OperationId", operationId);
                continue;
            }
            if (!spec->AllowOffloading) {
                YT_TLOG_DEBUG("Ignoring offloading since it is disabled in operation spec")
                    .With("OperationId", operationId);
                continue;
            }

            for (const auto& [offloadingPoolTreeName, offloadingPoolSettings] : offloadingSettings) {
                if (runtimeParameters->SchedulingOptionsPerPoolTree.contains(offloadingPoolTreeName)) {
                    YT_TLOG_DEBUG("Ignoring offloading pool since offloading pool tree is already used")
                        .With("OffloadingTreeId", offloadingPoolTreeName)
                        .With("OffloadingPool", offloadingPoolSettings->Pool)
                        .With("OperationId", operationId);
                } else {
                    auto tree = FindTree(offloadingPoolTreeName);
                    if (!tree) {
                        YT_TLOG_DEBUG("Ignoring offloading pool since offloading pool tree does not exist")
                            .With("OffloadingTreeId", offloadingPoolTreeName)
                            .With("OffloadingPool", offloadingPoolSettings->Pool)
                            .With("OperationId", operationId);
                    } else {
                        auto treeParams = New<TOperationPoolTreeRuntimeParameters>();
                        treeParams->Weight = offloadingPoolSettings->Weight;
                        const auto& poolName = offloadingPoolSettings->Pool.value_or(options->Pool.GetSpecifiedPoolName());
                        treeParams->Pool = tree->CreatePoolName(poolName, user);
                        treeParams->Tentative = offloadingPoolSettings->Tentative;
                        treeParams->ResourceLimits = offloadingPoolSettings->ResourceLimits;
                        treeParams->Offloading = true;
                        EmplaceOrCrash(runtimeParameters->SchedulingOptionsPerPoolTree, offloadingPoolTreeName, std::move(treeParams));
                    }
                }
            }
        }
    }

    void UpdateRuntimeParameters(
        const TOperationRuntimeParametersPtr& origin,
        const TOperationRuntimeParametersUpdatePtr& update,
        const std::string& user) override
    {
        YT_VERIFY(origin);

        for (auto& [poolTree, treeParams] : origin->SchedulingOptionsPerPoolTree) {
            std::optional<std::string> newPoolName = update->Pool;
            auto treeUpdateIt = update->SchedulingOptionsPerPoolTree.find(poolTree);
            if (treeUpdateIt != update->SchedulingOptionsPerPoolTree.end()) {
                newPoolName = treeUpdateIt->second->Pool;
                treeParams = UpdatePoolTreeRuntimeParameters(treeParams, treeUpdateIt->second);
            }

            // NB: root level attributes has higher priority.
            if (update->Weight) {
                treeParams->Weight = *update->Weight;
            }
            if (newPoolName) {
                treeParams->Pool = GetTree(poolTree)->CreatePoolName(*newPoolName, user);
            }
        }
    }

    TFuture<void> ValidateOperationRuntimeParameters(
        IOperation* operation,
        const TOperationRuntimeParametersPtr& runtimeParameters,
        bool validatePools) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        const auto& state = GetOperationState(operation->GetId());

        for (const auto& [treeId, schedulingOptions] : runtimeParameters->SchedulingOptionsPerPoolTree) {
            auto poolTrees = state->TreeIdToPoolNameMap();
            if (poolTrees.find(treeId) == poolTrees.end()) {
                THROW_ERROR_EXCEPTION("Pool tree %Qv was not configured for this operation", treeId);
            }
        }

        if (validatePools) {
            return ValidateOperationPoolsCanBeUsed(operation, runtimeParameters);
        } else {
            return OKFuture;
        }
    }

    TFuture<void> ValidateOperationPoolPermissions(
        const IOperation* operation,
        const std::string& user,
        EPermissionSet permissions,
        const TPoolPermissionValidationFilter& filter) override
    {
        auto operationId = operation->GetId();

        std::vector<TFuture<void>> futures;
        const auto& state = GetOperationState(operationId);
        for (const auto& [treeId, poolName] : state->TreeIdToPoolNameMap()) {
            if (auto tree = GetTree(treeId); filter.Matches(tree)) {
                futures.push_back(tree->ValidateOperationPoolPermissions(
                    operationId,
                    user,
                    permissions));
            }
        }

        if (futures.empty()) {
            return MakeFuture(TError("No operation pool trees are eligible for permission validation")
                .With("operation_id", operationId));
        }

        return AllSucceeded(futures);
    }

    void ValidatePoolLimitsOnPoolChange(
        IOperation* operation,
        const TOperationRuntimeParametersPtr& runtimeParameters) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        auto pools = GetOperationPools(runtimeParameters);
        for (const auto& [treeId, pool] : pools) {
            auto tree = GetTree(treeId);
            tree->ValidatePoolLimitsOnPoolChange(operation, pool);
        }
    }

    IYPathServicePtr GetOrchidService() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto dynamicOrchidService = CreateCompositeMapService();
        dynamicOrchidService->AddChild("pool_trees", New<TPoolTreeService>(this));
        return dynamicOrchidService;
    }

    void BuildOrchid(TFluentMap fluent) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        // Snapshot list of treeIds.
        auto treeIds = GetKeys(IdToTree_);

        THashMap<std::string, TJobResourcesWithDiskConfigPtr> guaranteedJobResources;
        guaranteedJobResources.reserve(IdToTree_.size());
        for (auto [treeId, tree] : IdToTree_) {
            if (const auto& guaranteedResources = tree->GetConfig()->GuaranteedJobResources) {
                guaranteedJobResources.emplace(treeId, guaranteedResources);
            }
        }

        fluent
            // COMPAT(ignat)
            .OptionalItem("default_fair_share_tree", DefaultTreeId_)
            .OptionalItem("default_pool_tree", DefaultTreeId_)
            .Item("last_metering_statistics_update_time").Value(LastMeteringStatisticsUpdateTime_)
            .Item("guaranteed_job_resources_per_pool_tree").Value(guaranteedJobResources)
            .Item("scheduling_info_per_pool_tree").DoMapFor(treeIds, [&] (TFluentMap fluent, const std::string& treeId) {
                auto tree = FindTree(treeId);
                if (!tree) {
                    return;
                }

                fluent
                    .Item(treeId).BeginMap()
                        .Do(BIND(&TStrategy::BuildTreeOrchid, MakeStrong(this), tree))
                    .EndMap();
            });
    }

    void ApplyJobMetricsDelta(TOperationIdToOperationJobMetrics operationIdToOperationJobMetrics) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        TForbidContextSwitchGuard contextSwitchGuard;

        THashMap<std::string, IPoolTreePtr> idToTree;
        if (auto snapshot = TreeSetSnapshot_.Acquire()) {
            idToTree = snapshot->BuildIdToTreeMapping();
        } else {
            return;
        }

        THashMap<std::string, THashMap<TOperationId, TJobMetrics>> treeIdToJobMetricDeltas;

        for (auto& [operationId, metricsPerTree] : operationIdToOperationJobMetrics) {
            for (auto& metrics : metricsPerTree) {
                auto treeIt = idToTree.find(metrics.TreeId);
                if (treeIt == idToTree.end()) {
                    continue;
                }

                const auto& state = GetOperationState(operationId);
                if (state->GetHost()->IsTreeErased(metrics.TreeId)) {
                    continue;
                }

                treeIdToJobMetricDeltas[metrics.TreeId].emplace(operationId, std::move(metrics.Metrics));
            }
        }

        for (auto& [treeId, jobMetricsPerOperation] : treeIdToJobMetricDeltas) {
            GetOrCrash(idToTree, treeId)->ApplyJobMetricsDelta(std::move(jobMetricsPerOperation));
        }
    }

    TFuture<void> ValidateOperationStart(const IOperation* operation) override
    {
        // A module may have been removed since a reviving operation was submitted.
        if (operation->GetState() == EOperationState::Starting) {
            if (auto error = CheckSpecifiedSchedulingModules(operation); !error.IsOK()) {
                return MakeFuture(std::move(error));
            }
        }
        return ValidateOperationPoolsCanBeUsed(operation, operation->GetRuntimeParameters());
    }

    THashMap<std::string, TError> GetPoolLimitViolations(
        const IOperation* operation,
        const TOperationRuntimeParametersPtr& runtimeParameters) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        auto pools = GetOperationPools(runtimeParameters);

        THashMap<std::string, TError> result;

        for (const auto& [treeId, pool] : pools) {
            auto tree = GetTree(treeId);
            try {
                tree->ValidatePoolLimits(operation, pool);
            } catch (TErrorException& ex) {
                result.emplace(treeId, std::move(ex.Error()));
            }
        }

        return result;
    }

    void OnFairShareProfilingAt(TInstant /*now*/) override
    {
        YT_ASSERT_INVOKER_AFFINITY(Host_->GetFairShareProfilingInvoker());

        TForbidContextSwitchGuard contextSwitchGuard;

        auto snapshot = TreeSetSnapshot_.Acquire();
        if (!snapshot) {
            return;
        }
        for (const auto& tree : snapshot->Trees()) {
            tree->ProfileFairShare();
        }
    }

    // NB: This function is public for testing purposes.
    void OnFairShareUpdateAt(TInstant now) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        YT_TLOG_INFO("Starting fair share update");

        std::vector<std::pair<std::string, IPoolTreePtr>> idToTree(IdToTree_.begin(), IdToTree_.end());
        std::sort(
            idToTree.begin(),
            idToTree.end(),
            [] (const auto& lhs, const auto& rhs) {
                return lhs.second->GetOperationCount() > rhs.second->GetOperationCount();
            });

        std::vector<TFuture<std::pair<IPoolTreePtr, TError>>> futures;
        for (const auto& [treeId, tree] : idToTree) {
            futures.push_back(tree->OnFairShareUpdateAt(now));
        }

        auto resultsOrError = WaitFor(AllSucceeded(futures));
        if (!resultsOrError.IsOK()) {
            Host_->Disconnect(resultsOrError);
            return;
        }

        if (auto delay = Config_->StrategyTestingOptions->DelayInsideFairShareUpdate) {
            TDelayedExecutor::WaitForDuration(*delay);
        }

        std::vector<IPoolTreePtr> snapshottedTrees;
        std::vector<TError> errors;

        const auto& results = resultsOrError.Value();
        for (const auto& [updatedTree, error] : results) {
            snapshottedTrees.push_back(updatedTree);
            if (!error.IsOK()) {
                errors.push_back(error);
            }
        }

        {
            // NB(eshcherbin): Make sure that snapshotted mapping in strategy and snapshots in trees are updated atomically.
            // This is necessary to maintain consistency between strategy and trees.
            TForbidContextSwitchGuard guard;

            std::sort(
                snapshottedTrees.begin(),
                snapshottedTrees.end(),
                [] (const auto& lhs, const auto& rhs) {
                    return lhs->GetId() < rhs->GetId();
                });

            TTreeSetTopology treeSetTopology;
            treeSetTopology.reserve(snapshottedTrees.size());
            for (const auto& tree : snapshottedTrees) {
                tree->FinishFairShareUpdate();
                treeSetTopology.emplace_back(tree->GetId(), tree->GetConfig()->NodeTagFilter);
            }

            if (treeSetTopology != TreeSetTopology_) {
                ++TreeSetTopologyVersion_;
                TreeSetTopology_ = treeSetTopology;
            }

            auto treeSetSnapshot = New<TPoolTreeSetSnapshot>(
                std::move(snapshottedTrees),
                TreeSetTopologyVersion_);
            TreeSetSnapshot_.Store(treeSetSnapshot);

            YT_TLOG_DEBUG("Stored updated pool tree snapshots");
        }

        if (!errors.empty()) {
            auto error = TError("Found pool configuration issues during fair share update")
                .With(std::move(errors));
            Host_->SetSchedulerAlert(ESchedulerAlertType::UpdateFairShare, error);
        } else {
            Host_->SetSchedulerAlert(ESchedulerAlertType::UpdateFairShare, TError());
        }

        // TODO(eshcherbin): Decouple storing persistent state from fair share update?
        Host_->InvokeStoringStrategyState(BuildPersistentState());

        YT_TLOG_INFO("Fair share successfully updated");
    }

    void OnFairShareEssentialLoggingAt(TInstant now) override
    {
        YT_ASSERT_INVOKER_AFFINITY(Host_->GetFairShareLoggingInvoker());

        TForbidContextSwitchGuard contextSwitchGuard;

        auto snapshot = TreeSetSnapshot_.Acquire();
        if (!snapshot) {
            return;
        }
        for (const auto& tree : snapshot->Trees()) {
            tree->EssentialLogFairShareAt(now);
        }
    }

    void OnFairShareLoggingAt(TInstant now) override
    {
        YT_ASSERT_INVOKER_AFFINITY(Host_->GetFairShareLoggingInvoker());

        TForbidContextSwitchGuard contextSwitchGuard;

        auto snapshot = TreeSetSnapshot_.Acquire();
        if (!snapshot) {
            return;
        }
        for (const auto& tree : snapshot->Trees()) {
            tree->LogFairShareAt(now);
        }
    }

    THashMap<std::string, TAccumulatedResourceDistribution> ExtractAccumulatedResourceDistributionForLogging(TOperationId operationId)
    {
        THashMap<std::string, TAccumulatedResourceDistribution> result;

        const auto& state = GetOperationState(operationId);
        for (const auto& [treeId, _] : state->TreeIdToPoolNameMap()) {
            const auto& accumulatedVolume = GetTree(treeId)->ExtractAccumulatedResourceDistributionForLogging(operationId);
            result.emplace(treeId, accumulatedVolume);
        }

        return result;
    }

    void ProcessAllocationUpdates(
        const std::vector<TAllocationUpdate>& allocationUpdates,
        THashSet<TAllocationId>* allocationsToPostpone,
        THashMap<TAllocationId, EAbortReason>* allocationsToAbort) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();
        YT_VERIFY(allocationsToPostpone->empty());
        YT_VERIFY(allocationsToAbort->empty());

        YT_TLOG_DEBUG("Processing allocation updates in strategy")
            .With("UpdateCount", allocationUpdates.size());

        THashMap<std::string, std::vector<TAllocationUpdate>> allocationUpdatesPerTree;
        for (const auto& allocationUpdate : allocationUpdates) {
            allocationUpdatesPerTree[allocationUpdate.TreeId].push_back(allocationUpdate);
        }

        THashMap<std::string, IPoolTreePtr> idToTree;
        if (auto snapshot = TreeSetSnapshot_.Acquire()) {
            idToTree = snapshot->BuildIdToTreeMapping();
        } else {
            return;
        }

        THashMap<std::string, TFuture<std::vector<NPolicy::TProcessAllocationUpdateResult>>> treeIdToUpdateFuture;
        treeIdToUpdateFuture.reserve(allocationUpdatesPerTree.size());

        {
            // Process every per-tree batch before this fiber can be suspended: per-allocation update
            // ordering relies on batches being applied (classic policy, synchronously here) or enqueued to
            // the control invoker (GPU policy) in drain order. A context switch here would let a later
            // batch overtake this one.
            TForbidContextSwitchGuard contextSwitchGuard;

            for (const auto& [treeId, treeAllocationUpdates] : allocationUpdatesPerTree) {
                auto it = idToTree.find(treeId);
                if (it == idToTree.end()) {
                    for (const auto& allocationUpdate : treeAllocationUpdates) {
                        if (allocationUpdate.Finished) {
                            // Allocation is finished but tree does not exist, nothing to do.
                            YT_TLOG_DEBUG("Dropping allocation update since pool tree is missing")
                                .With("OperationId", allocationUpdate.OperationId)
                                .With("AllocationId", allocationUpdate.AllocationId);
                        } else {
                            // Allocation is orphaned (does not belong to any tree), aborting it.
                            EmplaceOrCrash(*allocationsToAbort, allocationUpdate.AllocationId, EAbortReason::NonexistentPoolTree);
                        }
                    }

                    continue;
                }

                const auto& tree = it->second;
                EmplaceOrCrash(treeIdToUpdateFuture, treeId, tree->ProcessAllocationUpdates(treeAllocationUpdates));
            }
        }

        for (const auto& [treeId, future] : treeIdToUpdateFuture) {
            const auto& treeAllocationUpdates = GetOrCrash(allocationUpdatesPerTree, treeId);
            auto updateResults = WaitForFast(future)
                .ValueOrThrow();
            YT_VERIFY(updateResults.size() == treeAllocationUpdates.size());

            for (int index = 0; index < std::ssize(treeAllocationUpdates); ++index) {
                const auto& allocationUpdate = treeAllocationUpdates[index];
                const auto& updateResult = updateResults[index];

                if (updateResult.NeedToAbort) {
                    YT_TLOG_DEBUG("Aborting allocation update")
                        .With("OperationId", allocationUpdate.OperationId)
                        .With("AllocationId", allocationUpdate.AllocationId)
                        .With("UpdateStatus", updateResult.Status)
                        .With("AbortReason", updateResult.AbortReason);
                    YT_VERIFY(updateResult.AbortReason.has_value());
                    EmplaceOrCrash(*allocationsToAbort, allocationUpdate.AllocationId, *updateResult.AbortReason);
                }

                if (updateResult.NeedToPostpone) {
                    YT_TLOG_DEBUG("Postpone allocation update since operation is disabled or missing in snapshot")
                        .With("OperationId", allocationUpdate.OperationId)
                        .With("AllocationId", allocationUpdate.AllocationId)
                        .With("UpdateStatus", updateResult.Status)
                        .With("NeedToAbort", updateResult.NeedToAbort);
                    allocationsToPostpone->insert(allocationUpdate.AllocationId);
                }
            }
        }
    }

    void RegisterAllocationsFromRevivedOperation(TOperationId operationId, const std::vector<TAllocationPtr>& allocations) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        THashMap<std::string, std::vector<TAllocationPtr>> allocationsByTreeId;
        for (const auto& allocation : allocations) {
            allocationsByTreeId[allocation->GetTreeId()].push_back(allocation);
        }

        for (auto&& [treeId, allocations] : allocationsByTreeId) {
            auto tree = FindTree(treeId);
            // NB: operation can be missing in tree since ban.
            if (tree && tree->HasOperation(operationId)) {
                tree->RegisterAllocationsFromRevivedOperation(operationId, std::move(allocations));
            } else {
                YT_TLOG_INFO("Allocations are not registered in tree since operation is missing")
                    .With("OperationId", operationId)
                    .With("TreeId", treeId);
            }
        }
    }

    void EnableOperation(IOperation* host) override
    {
        auto operationId = host->GetId();
        const auto& state = GetOperationState(operationId);
        state->SetEnabled(true);
        for (const auto& [treeId, poolName] : state->TreeIdToPoolNameMap()) {
            if (auto tree = GetTree(treeId);
                tree->HasRunningOperation(operationId))
            {
                tree->EnableOperation(state);
            }
        }
        auto maybeUnschedulableReason = host->CheckUnschedulable();
        if (!maybeUnschedulableReason || maybeUnschedulableReason == EUnschedulableReason::NoPendingAllocations) {
            state->GetController()->UpdateGroupedNeededResources();
        }
    }

    TFuture<void> RegisterOrUpdateNode(
        TNodeId nodeId,
        const std::string& nodeAddress,
        const TBooleanFormulaTags& tags) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return BIND(&TStrategy::DoRegisterOrUpdateNode, MakeStrong(this))
            .AsyncVia(Host_->GetControlInvoker(EControlQueue::NodeTracker))
            .Run(nodeId, nodeAddress, tags);
    }

    void UnregisterNode(TNodeId nodeId, const std::string& nodeAddress) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        Host_->GetControlInvoker(EControlQueue::NodeTracker)->Invoke(
            BIND([this, this_ = MakeStrong(this), nodeId, nodeAddress] {
                // NOTE: If node is unregistered from node shard before it becomes online
                // then its id can be missing in the map.
                auto it = NodeIdToDescriptor_.find(nodeId);
                if (it == NodeIdToDescriptor_.end()) {
                    YT_TLOG_WARNING("Node is not registered at strategy")
                        .With("Address", nodeAddress);

                    return;
                }

                auto treeId = it->second.TreeId;
                if (treeId) {
                    const auto& tree = GetOrCrash(IdToTree_, *treeId);
                    UnregisterNodeInTree(tree, nodeId);
                } else {
                    NodeIdsWithoutTree_.erase(nodeId);
                    ProcessNodesWithoutPoolTreeAlert();
                }

                EraseOrCrash(NodeAddresses_, nodeAddress);
                NodeIdToDescriptor_.erase(it);

                YT_TLOG_INFO("Node was unregistered from strategy")
                    .With("Address", nodeAddress)
                    .With("TreeId", treeId);
            }));
    }

    void RegisterNodeInTree(const IPoolTreePtr& tree, TNodeId nodeId, const std::string& nodeAddress)
    {
        auto& treeNodeIds = GetOrCrash(NodeIdsPerTree_, tree->GetId());
        InsertOrCrash(treeNodeIds, nodeId);
        tree->RegisterNode(nodeId, nodeAddress);
    }

    void UnregisterNodeInTree(const IPoolTreePtr& tree, TNodeId nodeId)
    {
        auto& treeNodeIds = GetOrCrash(NodeIdsPerTree_, tree->GetId());
        EraseOrCrash(treeNodeIds, nodeId);
        tree->UnregisterNode(nodeId);
    }

    bool IsConnected() const override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        return Connected_;
    }

    void SetSchedulerTreeAlert(const std::string& treeId, ESchedulerAlertType alertType, const TError& alert) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        YT_VERIFY(IsSchedulerTreeAlertType(alertType));

        auto& alerts = TreeAlerts_[alertType];
        if (alert.IsOK()) {
            alerts.erase(treeId);
        } else {
            auto [it, inserted] = alerts.try_emplace(treeId);
            if (inserted) {
                it->second.FirstOccurrenceTime = TInstant::Now();
            }
            it->second.Error = alert;
        }
    }

    void UpdateSchedulerTreeAlerts()
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        auto now = TInstant::Now();
        for (const auto& [alertType, alertMessage] : GetSchedulerTreeAlertDescriptors()) {
            const auto& treeAlerts = TreeAlerts_[alertType];
            std::vector<TError> alerts;
            for (const auto& [treeId, alert] : treeAlerts) {
                if (alertType == ESchedulerAlertType::StaticPoolTreeConfigMismatch &&
                    now < alert.FirstOccurrenceTime + Config_->StaticPoolTreeConfigMismatchAlertGracePeriod)
                {
                    continue;
                }

                alerts.push_back(alert.Error
                    .With("tree_id", treeId));
            }

            Host_->SetSchedulerAlert(
                alertType,
                alerts.empty()
                    ? TError()
                    : TError(TRuntimeFormat(alertMessage))
                        .With(std::move(alerts)));
        }
    }

    //! Out of the pool trees specified for the operation, choose one most suitable tree
    //! depending on the operation's demand and current resource usage in each tree.
    TErrorOr<std::string> ChooseBestSingleTreeForOperation(
        TOperationId operationId,
        const TCompositeNeededResources& neededResources)
    {
        auto state = GetOperationState(operationId);
        bool considerGuaranteesForSingleTree = state->GetHost()->GetStrategySpec()->ConsiderGuaranteesForSingleTree;

        auto idToTree = [&] {
            auto snapshot = TreeSetSnapshot_.Acquire();
            YT_VERIFY(snapshot);
            return snapshot->BuildIdToTreeMapping();
        }();

        struct TSingleTreeOption
        {
            const std::string TreeId;
            const bool Empty = false;
            const bool ZeroGuarantee = false;
            const bool Pending = false;
            const double ReserveRatio = 0.0;
        };
        auto comparator = [&] (const TSingleTreeOption& lhs, const TSingleTreeOption& rhs) {
            if (considerGuaranteesForSingleTree && lhs.ZeroGuarantee != rhs.ZeroGuarantee) {
                return lhs.ZeroGuarantee < rhs.ZeroGuarantee;
            }
            if (lhs.Empty != rhs.Empty) {
                return lhs.Empty < rhs.Empty;
            }
            if (lhs.Pending != rhs.Pending) {
                return lhs.Pending < rhs.Pending;
            };
            return lhs.ReserveRatio > rhs.ReserveRatio;
        };

        std::vector<TSingleTreeOption> singleTreeOptions;
        for (const auto& [treeId, poolName] : state->TreeIdToPoolNameMap()) {
            YT_VERIFY(idToTree.contains(treeId));
            auto tree = idToTree[treeId];

            bool pending = !tree->IsSnapshottedOperationRunningInTree(operationId);

            auto totalResourceLimits = tree->GetSnapshottedTotalResourceLimits();
            bool empty = totalResourceLimits == TJobResources();

            // If pool is not present in the tree (e.g. due to poor timings or if it is an ephemeral pool),
            // then its demand and guaranteed resources ratio are considered to be zero.
            TResourceVector currentDemandShare;
            TResourceVector estimatedGuaranteeShare;
            if (auto poolStateSnapshot = tree->GetMaybeStateSnapshotForPool(poolName.GetPool())) {
                currentDemandShare = poolStateSnapshot->DemandShare;
                estimatedGuaranteeShare = poolStateSnapshot->EstimatedGuaranteeShare;
            }

            bool zeroGuarantee = considerGuaranteesForSingleTree &&
                Dominates(TResourceVector::Epsilon(), estimatedGuaranteeShare);

            auto newDemand = neededResources.GetNeededResourcesForTree(treeId);
            auto newDemandShare = TResourceVector::FromJobResources(newDemand, totalResourceLimits);
            auto modelDemandShare = newDemandShare + currentDemandShare;
            auto reserveShare = estimatedGuaranteeShare - modelDemandShare;

            // TODO(eshcherbin): Perhaps we need to add a configurable main resource for each tree and compare the shares of this resource.
            double currentReserveRatio = std::numeric_limits<double>::max();
            #define XX(name, Name) \
                if (totalResourceLimits.Get##Name() > static_cast<std::decay_t<decltype(totalResourceLimits.Get##Name())>>(0L)) { \
                    currentReserveRatio = std::min(currentReserveRatio, reserveShare[EJobResourceType::Name]); \
                }
            ITERATE_JOB_RESOURCES(XX)
            #undef XX

            YT_TLOG_DEBUG("Considering candidate single tree for operation")
                .With("Pending", pending)
                .With("Empty", empty)
                .With("ZeroGuarantee", zeroGuarantee)
                .WithFormat("NewDemandShare", "%.6g", newDemandShare)
                .WithFormat("CurrentDemandShare", "%.6g", currentDemandShare)
                .WithFormat("ModelDemandShare", "%.6g", modelDemandShare)
                .WithFormat("EstimatedGuaranteeShare", "%.6g", estimatedGuaranteeShare)
                .WithFormat("ReserveShare", "%.6g", reserveShare)
                .With("CurrentReserveRatio", currentReserveRatio)
                .With("TotalResourceLimits", FormatResources(totalResourceLimits))
                .With("TreeId", treeId)
                .With("OperationId", operationId);

            singleTreeOptions.push_back(TSingleTreeOption{
                .TreeId = treeId,
                .Empty = empty,
                .ZeroGuarantee = zeroGuarantee,
                .Pending = pending,
                .ReserveRatio = currentReserveRatio,
            });
        }

        auto bestTree = *std::ranges::min_element(singleTreeOptions, comparator);

        if (considerGuaranteesForSingleTree && bestTree.ZeroGuarantee) {
            auto serializedTreeOptions = BuildYsonStringFluently()
                .DoListFor(singleTreeOptions, [&] (TFluentList fluent, const TSingleTreeOption& treeOption) {
                    fluent.Item()
                        .BeginMap()
                            .Item("tree_id").Value(treeOption.TreeId)
                            .Item("empty").Value(treeOption.Empty)
                            .Item("zero_guarantee").Value(treeOption.ZeroGuarantee)
                            .Item("pending").Value(treeOption.Pending)
                            .Item("reserve_ratio").Value(treeOption.ReserveRatio)
                        .EndMap();
                });
            return TError("Found no best single non-empty tree for operation")
                .With("tree_options", serializedTreeOptions);
        }

        YT_TLOG_DEBUG("Best tree selected for operation")
            .With("BestTree", bestTree.TreeId)
            .With("OperationId", operationId);

        return bestTree.TreeId;
    }

    TError OnOperationMaterialized(
        TOperationId operationId,
        bool scheduleInSingleTree,
        const TCompositeNeededResources& neededResources,
        bool revivedFromSnapshot,
        std::vector<std::string>* treeIdsToErase) override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        TForbidContextSwitchGuard contextSwitchGuard;

        for (const auto& [treeId, _] : GetOperationState(operationId)->TreeIdToPoolNameMap()) {
            auto tree = GetTree(treeId);
            auto error = tree->OnOperationMaterialized(operationId, revivedFromSnapshot);
            if (!error.IsOK()) {
                return error;
            }
        }

        // TODO(eshcherbin): Move to std::string.
        auto unregisterFromTrees = [&] (std::vector<std::string>&& treeIds) {
            for (auto&& treeId : treeIds) {
                UnregisterOperationFromTree(operationId, treeId);
                treeIdsToErase->push_back(std::move(treeId));
            }
        };

        {
            std::vector<std::string> treeIdsToUnregister;
            auto error = CheckOperationJobResourceLimitsRestrictions(operationId, revivedFromSnapshot, &treeIdsToUnregister);
            if (!error.IsOK()) {
                return error;
            }

            if (!treeIdsToUnregister.empty()) {
                YT_TLOG_DEBUG("Unregistering operation from trees due to job resource limits restrictions violations")
                    .With("OperationId", operationId)
                    .With("Trees", treeIdsToUnregister);

                unregisterFromTrees(std::move(treeIdsToUnregister));
            }
        }

        if (scheduleInSingleTree) {
            auto errorOrTree = ChooseBestSingleTreeForOperation(operationId, neededResources);
            if (!errorOrTree.IsOK()) {
                return errorOrTree;
            }

            const auto& state = GetOperationState(operationId);

            // TODO(eshcherbin): Do we really need this?
            for (const auto& [treeId, treeRuntimeParameters] : state->GetHost()->GetRuntimeParameters()->SchedulingOptionsPerPoolTree) {
                YT_VERIFY(!treeRuntimeParameters->Tentative);
                YT_VERIFY(!treeRuntimeParameters->Probing);
            }

            auto bestTree = errorOrTree.ValueOrThrow();
            std::vector<std::string> treeIdsToUnregister;
            for (const auto& [treeId, _] : state->TreeIdToPoolNameMap()) {
                if (treeId != bestTree) {
                    treeIdsToUnregister.push_back(treeId);
                }
            }

            unregisterFromTrees(std::move(treeIdsToUnregister));
        }

        if (auto error = CheckOperationSchedulingInSeveralTreesAllowed(operationId);
            !error.IsOK())
        {
            return error;
        }

        return {};
    }

    TError CheckOperationJobResourceLimitsRestrictions(
        TOperationId operationId,
        bool revivedFromSnapshot,
        std::vector<std::string>* treeIdsToUnregister)
    {
        auto state = GetOperationState(operationId);
        std::vector<std::pair<std::string, TError>> jobResourceLimitsRestrictionsErrors;
        for (const auto& [treeId, _] : state->TreeIdToPoolNameMap()) {
            auto tree = GetTree(treeId);
            auto error = tree->CheckOperationJobResourceLimitsRestrictions(operationId, revivedFromSnapshot);
            if (!error.IsOK()) {
                jobResourceLimitsRestrictionsErrors.emplace_back(treeId, std::move(error));
            }
        }

        if (size(jobResourceLimitsRestrictionsErrors) == size(state->TreeIdToPoolNameMap())) {
            return TError("Job resource demand restriction violated in all pool trees")
                .With(GetIths<1>(jobResourceLimitsRestrictionsErrors));
        } else if (!jobResourceLimitsRestrictionsErrors.empty()) {
            *treeIdsToUnregister = GetIths<0>(jobResourceLimitsRestrictionsErrors);
        }

        return {};
    }

    TError CheckOperationSchedulingInSeveralTreesAllowed(TOperationId operationId)
    {
        auto state = GetOperationState(operationId);
        std::vector<TError> multiTreeSchedulingErrors;
        for (const auto& [treeId, _] : state->TreeIdToPoolNameMap()) {
            auto tree = GetTree(treeId);
            if (auto error = tree->CheckOperationSchedulingInSeveralTreesAllowed(operationId); !error.IsOK()) {
                multiTreeSchedulingErrors.push_back(TError("Scheduling in several trees is forbidden by %Qv tree's configuration", treeId)
                    .With(std::move(error)));
            }
        }

        if (!multiTreeSchedulingErrors.empty() && size(state->TreeIdToPoolNameMap()) > 1) {
            return TError("Scheduling in several trees is forbidden by some trees' configuration")
                .With(std::move(multiTreeSchedulingErrors));
        }

        return {};
    }

    void ScanPendingOperations() override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        for (const auto& [_, tree] : IdToTree_) {
            tree->TryRunAllPendingOperations();
        }
    }

    TFuture<void> GetFullFairShareUpdateFinished() override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        return FairShareUpdateExecutor_->GetExecutedEvent();
    }

    void OnBuildResourceMetering()
    {
        DoBuildResourceMeteringAt(TInstant::Now());
    }

    TPersistentStrategyStatePtr BuildPersistentState()
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        auto result = New<TPersistentStrategyState>();
        for (const auto& [treeId, tree] : IdToTree_) {
            EmplaceOrCrash(result->TreeStates, treeId, tree->BuildPersistentState());
        }
        return result;
    }

    void BuildSchedulingAttributesForNode(
        TNodeId nodeId,
        const std::string& nodeAddress,
        const TBooleanFormulaTags& nodeTags,
        TFluentMap fluent) const override
    {
        if (auto tree = FindTreeForNode(nodeAddress, nodeTags)) {
            fluent.Item("tree").Value(tree->GetId());
            tree->BuildSchedulingAttributesForNode(nodeId, fluent);
        } else {
            fluent.Item("tree").Entity();
        }
    }

    std::optional<std::string> GetMaybeTreeIdForNode(TNodeId nodeId) const override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        return GetOrDefault(NodeIdToDescriptor_, nodeId).TreeId;
    }

private:
    class TPoolTreeService;
    friend class TPoolTreeService;

    struct TTreeAlert
    {
        TError Error;
        TInstant FirstOccurrenceTime;
    };

    // Thread affinity: Control.
    TStrategyConfigPtr Config_;
    // Thread affinity: any.
    TAtomicIntrusivePtr<TStrategyConfig> AtomicConfig_;

    IStrategyHost* const Host_;

    DECLARE_THREAD_AFFINITY_SLOT(ControlThread);

    const std::vector<IInvokerPtr> FeasibleInvokers_;

    mutable NLogging::TLogger Logger;

    TPeriodicExecutorPtr FairShareProfilingExecutor_;
    TPeriodicExecutorPtr FairShareUpdateExecutor_;
    TPeriodicExecutorPtr FairShareLoggingExecutor_;
    TPeriodicExecutorPtr AccumulatedResourceDistributionLoggingExecutor_;
    TPeriodicExecutorPtr GroupedNeededResourcesUpdateExecutor_;
    TPeriodicExecutorPtr ResourceMeteringExecutor_;
    TPeriodicExecutorPtr ResourceUsageUpdateExecutor_;
    TPeriodicExecutorPtr SchedulerTreeAlertsUpdateExecutor_;

    THashMap<TOperationId, TStrategyOperationStatePtr> OperationIdToOperationState_;

    using TPoolTreeMap = THashMap<std::string, IPoolTreePtr>;
    TPoolTreeMap IdToTree_;
    bool Initialized_ = false;

    std::optional<std::string> DefaultTreeId_;

    // NB(eshcherbin): Note that these pool tree mapping are only *snapshot* of actual mapping.
    // We should not expect that the set of trees or their structure in the snapshot are the same as
    // in the current |IdToTree_| map. Snapshots could be a little bit behind.
    TAtomicIntrusivePtr<TPoolTreeSetSnapshot> TreeSetSnapshot_;

    // Topology describes set of trees and their node filters.
    using TTreeSetTopology = std::vector<std::pair<std::string, TSchedulingTagFilter>>;
    TTreeSetTopology TreeSetTopology_;
    int TreeSetTopologyVersion_ = 0;

    TInstant ConnectionTime_;
    TInstant LastMeteringStatisticsUpdateTime_;
    TMeteringMap MeteringStatistics_;

    struct TStrategyExecNodeDescriptor
    {
        TBooleanFormulaTags Tags;
        std::string Address;
        std::optional<std::string> TreeId;
    };

    THashMap<TNodeId, TStrategyExecNodeDescriptor> NodeIdToDescriptor_;
    THashSet<std::string> NodeAddresses_;
    THashMap<std::string, TNodeIdSet> NodeIdsPerTree_;
    TNodeIdSet NodeIdsWithoutTree_;

    TYsonString LastPoolTreesYson_;
    TYsonString LastTemplatePoolTreeConfigMapYson_;

    TEnumIndexedArray<ESchedulerAlertType, THashMap<std::string, TTreeAlert>> TreeAlerts_;

    bool Connected_ = false;

    // NB: re2::RE2 does not have default constructor.
    std::optional<re2::RE2> EphemeralPoolNameRegex_;

    struct TPoolTreeDescription
    {
        std::string Id;
        bool Tentative = false;
        bool Probing = false;
    };

    std::vector<TPoolTreeDescription> ParsePoolTrees(const TOperationSpecBasePtr& spec, EOperationType operationType) const
    {
        if (spec->PoolTrees) {
            for (const auto& treeId : *spec->PoolTrees) {
                if (!FindTree(treeId)) {
                    THROW_ERROR_EXCEPTION("Pool tree %Qv not found", treeId);
                }
            }
        }

        THashSet<std::string> tentativePoolTrees;
        if (spec->TentativePoolTrees) {
            tentativePoolTrees = *spec->TentativePoolTrees;
        } else if (spec->UseDefaultTentativePoolTrees) {
            tentativePoolTrees = Config_->DefaultTentativePoolTrees;
        }

        if (!tentativePoolTrees.empty() && (!spec->PoolTrees || spec->PoolTrees->empty())) {
            THROW_ERROR_EXCEPTION("Regular pool trees must be explicitly specified for tentative pool trees to work properly");
        }

        for (const auto& tentativePoolTree : tentativePoolTrees) {
            if (spec->PoolTrees && spec->PoolTrees->contains(tentativePoolTree)) {
                THROW_ERROR_EXCEPTION("Regular and tentative pool trees must not intersect");
            }
        }

        std::vector<TPoolTreeDescription> result;
        if (spec->PoolTrees) {
            for (const auto& treeId : *spec->PoolTrees) {
                result.push_back(TPoolTreeDescription{.Id = treeId});
            }
        } else {
            if (!DefaultTreeId_) {
                THROW_ERROR_EXCEPTION(
                    NScheduler::EErrorCode::PoolTreesAreUnspecified,
                    "Failed to determine fair-share tree for operation since "
                    "valid pool trees are not specified and default fair-share tree is not configured");
            }
            result.push_back(TPoolTreeDescription{.Id = *DefaultTreeId_});
        }

        if (result.empty()) {
            THROW_ERROR_EXCEPTION(
                NScheduler::EErrorCode::PoolTreesAreUnspecified,
                "No pool trees are specified for operation");
        }

        // Data shuffling shouldn't be launched in tentative trees.
        for (const auto& treeId : tentativePoolTrees) {
            if (auto tree = FindTree(treeId)) {
                auto nonTentativeOperationTypesInTree = tree->GetConfig()->NonTentativeOperationTypes;
                const auto& noTentativePoolOperationTypes = nonTentativeOperationTypesInTree
                    ? *nonTentativeOperationTypesInTree
                    : Config_->OperationsWithoutTentativePoolTrees;
                if (noTentativePoolOperationTypes.find(operationType) == noTentativePoolOperationTypes.end()) {
                    result.push_back(TPoolTreeDescription{
                        .Id = treeId,
                        .Tentative = true,
                    });
                }
            } else {
                if (!spec->TentativeTreeEligibility->IgnoreMissingPoolTrees) {
                    THROW_ERROR_EXCEPTION("Pool tree %Qv not found", treeId);
                }
            }
        }

        if (spec->ProbingPoolTree) {
            for (const auto& desc : result) {
                if (desc.Id == *spec->ProbingPoolTree) {
                    THROW_ERROR_EXCEPTION("Probing pool tree must not be in regular or tentative pool tree lists")
                        .With("pool_tree", desc.Id)
                        .With("is_tentative", desc.Tentative);
                }
            }

            if (auto tree = FindTree(spec->ProbingPoolTree.value())) {
                result.push_back(TPoolTreeDescription{
                    .Id = *spec->ProbingPoolTree,
                    .Probing = true,
                });
            } else {
                THROW_ERROR_EXCEPTION("Probing pool tree %Qv not found", spec->ProbingPoolTree.value());
            }
        }

        return result;
    }

    int FindTreeIndexForNode(
        const std::vector<IPoolTreePtr>& trees,
        const std::string& nodeAddress,
        const TBooleanFormulaTags& nodeTags) const
    {
        bool hasMultipleMatchingTrees = false;
        int treeIndex = InvalidTreeIndex;
        for (int index = 0; index < std::ssize(trees); ++index) {
            const auto& tree = trees[index];
            if (!tree->GetSnapshottedConfig()->NodeTagFilter.CanSchedule(nodeTags)) {
                continue;
            }
            if (treeIndex != InvalidTreeIndex) {
                // Found second matching tree, skip scheduling.
                treeIndex = InvalidTreeIndex;
                hasMultipleMatchingTrees = true;
                break;
            }
            treeIndex = index;
        }

        if (treeIndex == InvalidTreeIndex) {
            if (hasMultipleMatchingTrees) {
                YT_TLOG_INFO("Node belongs to multiple fair-share trees")
                    .With("Address", nodeAddress);
            } else {
                YT_TLOG_INFO("Node does not belong to any fair-share tree")
                    .With("Address", nodeAddress);
            }
        }
        return treeIndex;
    }

    std::pair<IPoolTreePtr, TMatchingTreeCookie> FindTreeForNodeWithCookie(
        const std::string& nodeAddress,
        const TBooleanFormulaTags& nodeTags,
        TMatchingTreeCookie cookie) const
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto snapshot = TreeSetSnapshot_.Acquire();
        if (!snapshot) {
            return {nullptr, TMatchingTreeCookie{}};
        }

        const auto& trees = snapshot->Trees();
        if (cookie.TreeIndex != InvalidTreeIndex &&
            snapshot->GetTopologyVersion() == cookie.TreeSetTopologyVersion)
        {
            return {trees[cookie.TreeIndex], std::move(cookie)};
        }

        auto treeIndex = FindTreeIndexForNode(trees, nodeAddress, nodeTags);
        if (treeIndex == InvalidTreeIndex) {
            return {nullptr, TMatchingTreeCookie{}};
        } else {
            return {trees[treeIndex], TMatchingTreeCookie{snapshot->GetTopologyVersion(), treeIndex}};
        }
    }

    IPoolTreePtr FindTreeForNode(const std::string& nodeAddress, const TBooleanFormulaTags& nodeTags) const
    {
        auto snapshot = TreeSetSnapshot_.Acquire();
        if (!snapshot) {
            return nullptr;
        }

        const auto& trees = snapshot->Trees();
        auto treeIndex = FindTreeIndexForNode(trees, nodeAddress, nodeTags);
        return treeIndex == InvalidTreeIndex ? nullptr : trees[treeIndex];
    }

    TError CheckSpecifiedSchedulingModules(const IOperation* operation) const
    {
        for (const auto& [treeId, options] : operation->GetRuntimeParameters()->SchedulingOptionsPerPoolTree) {
            if (options->Offloading) {
                continue;
            }

            const auto spec = operation->GetStrategySpecForTree(treeId);
            if (!spec->SchedulingModules) {
                continue;
            }

            const auto tree = FindTree(treeId);
            if (!tree) {
                return TError("Pool tree %Qv not found", treeId);
            }

            std::vector<std::string> unknownModules;
            for (const auto& module : *spec->SchedulingModules) {
                if (!tree->IsKnownSchedulingModule(module)) {
                    unknownModules.push_back(module);
                }
            }
            if (!unknownModules.empty()) {
                std::ranges::sort(unknownModules);
                auto quotedModules = JoinToString(
                    unknownModules,
                    [] (TStringBuilderBase* builder, const std::string& module) {
                        builder->AppendFormat("%Qv", module);
                    });
                return TError("Unknown scheduling modules in pool tree %Qv: %v", treeId, quotedModules)
                    .With("tree_id", treeId)
                    .With("unknown_modules", unknownModules);
            }
        }
        return {};
    }

    TFuture<void> ValidateOperationPoolsCanBeUsed(const IOperation* operation, const TOperationRuntimeParametersPtr& runtimeParameters)
    {
        if (IdToTree_.empty()) {
            THROW_ERROR_EXCEPTION("Scheduler strategy does not have configured fair-share trees");
        }

        auto spec = operation->GetStrategySpec();
        auto pools = GetOperationPools(runtimeParameters);

        std::vector<TFuture<void>> futures;

        for (const auto& [treeId, pool] : pools) {
            auto tree = GetTree(treeId);
            futures.push_back(tree->ValidateOperationPoolsCanBeUsed(operation, pool));
        }

        return AllSucceeded(futures);
    }

    const re2::RE2& GetEphemeralPoolNameRegex() const override
    {
        return *EphemeralPoolNameRegex_;
    }

    TStrategyOperationStatePtr FindOperationState(TOperationId operationId) const
    {
        auto it = OperationIdToOperationState_.find(operationId);
        if (it == OperationIdToOperationState_.end()) {
            return nullptr;
        }
        return it->second;
    }

    TStrategyOperationStatePtr GetOperationState(TOperationId operationId) const
    {
        return GetOrCrash(OperationIdToOperationState_, operationId);
    }

    IPoolTreePtr FindTree(const std::string& id) const
    {
        auto treeIt = IdToTree_.find(id);
        return treeIt != IdToTree_.end() ? treeIt->second : nullptr;
    }

    IPoolTreePtr GetTree(const std::string& id) const
    {
        auto tree = FindTree(id);
        YT_VERIFY(tree);
        return tree;
    }

    void DoBuildOperationProgress(
        void (IPoolTree::*method)(TOperationId operationId, TFluentMap fluent) const,
        TOperationId operationId,
        TFluentMap fluent)
    {
        const auto& state = GetOperationState(operationId);
        const auto& pools = state->TreeIdToPoolNameMap();

        fluent
            .Item("scheduling_info_per_pool_tree")
                .DoMapFor(pools, [&] (TFluentMap fluent, const std::pair<std::string, TPoolName>& value) {
                    const auto& treeId = value.first;
                    auto tree = GetTree(treeId);

                    fluent
                        .Item(treeId).BeginMap()
                            .Do(BIND(method, tree, operationId))
                        .EndMap();
                });
    }

    void OnOperationRunningInTree(IPoolTree* tree, TOperationId operationId) const
    {
        YT_VERIFY(tree->HasRunningOperation(operationId));

        auto state = GetOperationState(operationId);
        Host_->MarkOperationAsRunningInStrategy(operationId);

        if (state->GetEnabled()) {
            tree->EnableOperation(state);
        }
    }

    TStrategyTreeConfigPtr ParsePoolTreeConfig(
        const INodePtr& poolTreeNode,
        const INodePtr& patchConfigNode = nullptr) const
    {
        const auto& attributes = poolTreeNode->Attributes();
        auto configYson = attributes.FindYson(TreeConfigAttributeName);
        if (!configYson) {
            configYson = BuildYsonStringFluently()
                .BeginMap()
                .EndMap();
        }

        return patchConfigNode
            ? ConvertTo<TStrategyTreeConfigPtr>(PatchNode(patchConfigNode, ConvertToNode(configYson)))
            : ConvertTo<TStrategyTreeConfigPtr>(configYson);
    }

    TStrategyTreeConfigPtr BuildConfig(
        const IMapNodePtr& poolTreesMap,
        const THashMap<std::string, TPoolTreesTemplateConfigPtr>& templatePoolTreeConfigMap,
        const std::string& treeId) const
    {
        struct TPoolTreesTemplateConfigInfoView
        {
            TStringBuf Name;
            const TPoolTreesTemplateConfig* Config;
        };

        const auto& poolTreeAttributes = poolTreesMap->GetChildOrThrow(treeId);

        std::vector<TPoolTreesTemplateConfigInfoView> matchedTemplateConfigs;

        for (const auto& [name, value] : templatePoolTreeConfigMap) {
            if (value->Filter && NRe2::TRe2::FullMatch(treeId.data(), *value->Filter)) {
                matchedTemplateConfigs.push_back({name, value.Get()});
            }
        }

        if (matchedTemplateConfigs.empty()) {
            return ParsePoolTreeConfig(poolTreeAttributes);
        }

        std::sort(
            std::begin(matchedTemplateConfigs),
            std::end(matchedTemplateConfigs),
            [] (const TPoolTreesTemplateConfigInfoView first, const TPoolTreesTemplateConfigInfoView second) {
                return first.Config->Priority < second.Config->Priority;
            });

        INodePtr compiledConfigNode = GetEphemeralNodeFactory()->CreateMap();
        for (const auto& config : matchedTemplateConfigs) {
            compiledConfigNode = PatchNode(compiledConfigNode, config.Config->Config);
        }

        return ParsePoolTreeConfig(poolTreeAttributes, compiledConfigNode);
    }

    void CollectTreeChanges(
        const IMapNodePtr& poolsMap,
        THashSet<std::string>* treeIdsToAdd,
        THashSet<std::string>* treeIdsToRemove,
        THashSet<std::string>* treeIdsWithChangedFilter,
        THashMap<std::string, TSchedulingTagFilter>* treeIdToFilter) const
    {
        for (const auto& key : poolsMap->GetKeys()) {
            if (IdToTree_.find(key) == IdToTree_.end()) {
                treeIdsToAdd->insert(key);
                try {
                    auto config = ParsePoolTreeConfig(poolsMap->FindChild(key));
                    treeIdToFilter->emplace(key, config->NodeTagFilter);
                } catch (const std::exception&) {
                    // Do nothing, alert will be set later.
                    continue;
                }
            }
        }

        for (const auto& [treeId, tree] : IdToTree_) {
            auto child = poolsMap->FindChild(treeId);
            if (!child) {
                treeIdsToRemove->insert(treeId);
                continue;
            }

            try {
                auto config = ParsePoolTreeConfig(child);
                treeIdToFilter->emplace(treeId, config->NodeTagFilter);

                if (config->NodeTagFilter != tree->GetNodeTagFilter()) {
                    treeIdsWithChangedFilter->insert(treeId);
                }
            } catch (const std::exception&) {
                // Do nothing, alert will be set later.
                continue;
            }
        }
    }

    TPoolTreeMap ConstructUpdatedTreeMap(
        const IMapNodePtr& poolTreesMap,
        const THashSet<std::string>& treeIdsToAdd,
        const THashSet<std::string>& treeIdsToRemove,
        const THashMap<std::string, TPoolTreesTemplateConfigPtr>& templatePoolTreeConfigMap,
        std::vector<TError>* errors)
    {
        TPoolTreeMap trees;

        for (const auto& treeId : treeIdsToAdd) {
            TStrategyTreeConfigPtr treeConfig;
            try {
                treeConfig = BuildConfig(poolTreesMap, templatePoolTreeConfigMap, treeId);
            } catch (const std::exception& ex) {
                auto error = TError("Error parsing configuration of tree %Qv", treeId)
                    .With(ex);
                errors->push_back(error);
                YT_TLOG_WARNING("Error parsing tree configuration")
                    .With("TreeId", treeId)
                    .With(ex);
                continue;
            }

            auto tree = CreatePoolTree(treeConfig, Config_, this, Host_, FeasibleInvokers_, treeId);
            tree->SubscribeOperationRunning(BIND_NO_PROPAGATE(
                &TStrategy::OnOperationRunningInTree,
                Unretained(this),
                Unretained(tree.Get())));

            trees.emplace(treeId, tree);
        }

        for (const auto& [treeId, tree] : IdToTree_) {
            if (treeIdsToRemove.find(treeId) == treeIdsToRemove.end()) {
                trees.emplace(treeId, tree);
            }
        }

        return trees;
    }

    bool CheckTreesConfiguration(const THashMap<std::string, TSchedulingTagFilter>& treeIdToFilter, std::vector<TError>* errors) const
    {
        THashMap<TNodeId, std::vector<std::string>> nodeIdToTreeIds;
        for (const auto& [nodeId, descriptor] : NodeIdToDescriptor_) {
            for (const auto& [treeId, filter] : treeIdToFilter) {
                if (filter.CanSchedule(descriptor.Tags)) {
                    nodeIdToTreeIds[nodeId].push_back(treeId);
                }
            }
        }

        for (const auto& [nodeId, treeIds] : nodeIdToTreeIds) {
            if (treeIds.size() > 1) {
                errors->emplace_back(
                    TError("Cannot update fair-share trees since there is node that belongs to multiple trees")
                        .With("node_id", nodeId)
                        .With("matched_trees", treeIds)
                        .With("node_address", GetOrCrash(NodeIdToDescriptor_, nodeId).Address));
                return false;
            }
        }

        return true;
    }

    void UpdateTreesConfigs(
        const IMapNodePtr& poolTreesMap,
        const TPoolTreeMap& trees,
        const THashMap<std::string, TPoolTreesTemplateConfigPtr>& templatePoolTreeConfigMap,
        std::vector<TError>* errors,
        std::vector<std::string>* updatedTreeIds) const
    {
        for (const auto& [treeId, tree] : trees) {
            auto child = poolTreesMap->GetChildOrThrow(treeId);

            bool treeConfigChanged = false;
            try {
                const auto& config = BuildConfig(poolTreesMap, templatePoolTreeConfigMap, treeId);
                treeConfigChanged = tree->UpdateConfig(config);
            } catch (const std::exception& ex) {
                auto error = TError("Failed to configure tree %Qv, defaults will be used", treeId)
                    .With(ex);
                errors->push_back(error);
                continue;
            }

            auto updateResult = tree->UpdatePools(child, treeConfigChanged);
            if (!updateResult.Error.IsOK()) {
                errors->push_back(updateResult.Error);
            }
            if (updateResult.Updated) {
                updatedTreeIds->push_back(treeId);
            }
        }
    }

    void RemoveTreesFromOperationStates(
        const THashSet<std::string>& treeIdsToRemove,
        std::vector<TOperationId>* orphanedOperationIds,
        std::vector<TOperationId>* operationsToFlush)
    {
        if (treeIdsToRemove.empty()) {
            return;
        }

        THashMap<TOperationId, THashSet<std::string>> operationIdToTreeIds;
        THashMap<std::string, THashSet<TOperationId>> treeIdToOperationIds;

        for (const auto& [operationId, operationState] : OperationIdToOperationState_) {
            const auto& poolsMap = operationState->TreeIdToPoolNameMap();
            for (const auto& [treeId, pool] : poolsMap) {
                YT_VERIFY(operationIdToTreeIds[operationId].insert(treeId).second);
                YT_VERIFY(treeIdToOperationIds[treeId].insert(operationId).second);
            }
        }

        for (const auto& treeId : treeIdsToRemove) {
            auto it = treeIdToOperationIds.find(treeId);

            // No operations are running in this tree.
            if (it == treeIdToOperationIds.end()) {
                continue;
            }

            // Unregister operations in removed tree and update their tree set.
            for (auto operationId : it->second) {
                const auto& state = GetOperationState(operationId);
                GetTree(treeId)->UnregisterOperation(state);
                EraseOrCrash(state->TreeIdToPoolNameMap(), treeId);

                auto& treeSet = GetOrCrash(operationIdToTreeIds, operationId);
                EraseOrCrash(treeSet, treeId);
            }
        }

        for (const auto& [operationId, treeSet] : operationIdToTreeIds) {
            const auto& state = GetOperationState(operationId);

            std::vector<std::string> treeIdsToErase;
            for (auto [treeId, options] : state->GetHost()->GetRuntimeParameters()->SchedulingOptionsPerPoolTree) {
                if (treeSet.find(treeId) == treeSet.end()) {
                    treeIdsToErase.push_back(treeId);
                }
            }

            if (!treeIdsToErase.empty()) {
                YT_TLOG_INFO("Removing operation from deleted trees")
                    .With("OperationId", operationId)
                    .With("TreeIds", treeIdsToErase);

                state->GetHost()->EraseTrees(treeIdsToErase);
                operationsToFlush->push_back(operationId);
            }

            if (treeSet.empty()) {
                orphanedOperationIds->push_back(operationId);
            }
        }
    }

    void AbortOrphanedOperations(const std::vector<TOperationId>& operationIds)
    {
        for (auto operationId : operationIds) {
            if (OperationIdToOperationState_.find(operationId) != OperationIdToOperationState_.end()) {
                Host_->AbortOperation(
                    operationId,
                    TError("No suitable fair-share trees to schedule operation"));
            }
        }
    }

    void FlushOperationNodes(const std::vector<TOperationId>& operationIds)
    {
        for (auto operationId : operationIds) {
            Host_->FlushOperationNode(operationId);
        }
    }

    void DoRegisterOrUpdateNode(
        TNodeId nodeId,
        const std::string& nodeAddress,
        const TBooleanFormulaTags& tags)
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        std::vector<std::string> treeIds;
        for (const auto& [treeId, tree] : IdToTree_) {
            if (tree->GetNodeTagFilter().CanSchedule(tags)) {
                treeIds.push_back(treeId);
            }
        }

        std::optional<std::string> treeId;
        if (treeIds.size() == 0) {
            NodeIdsWithoutTree_.insert(nodeId);
        } else if (treeIds.size() == 1) {
            NodeIdsWithoutTree_.erase(nodeId);
            treeId = treeIds[0];
        } else {
            THROW_ERROR_EXCEPTION("Node belongs to more than one pool tree")
                .With("node_address", nodeAddress)
                .With("matched_pool_trees", treeIds);
        }

        auto it = NodeIdToDescriptor_.find(nodeId);
        if (it == NodeIdToDescriptor_.end()) {
            THROW_ERROR_EXCEPTION_IF(NodeAddresses_.contains(nodeAddress),
                "Duplicate node address %Qv found for new node id %v",
                nodeAddress,
                nodeId);

            EmplaceOrCrash(
                NodeIdToDescriptor_,
                nodeId,
                TStrategyExecNodeDescriptor{
                    .Tags = tags,
                    .Address = nodeAddress,
                    .TreeId = treeId,
                });
            NodeAddresses_.insert(nodeAddress);

            if (treeId) {
                const auto& tree = GetOrCrash(IdToTree_, *treeId);
                RegisterNodeInTree(tree, nodeId, nodeAddress);
            }

            YT_TLOG_INFO("Node was registered at strategy")
                .With("NodeId", nodeId)
                .With("Address", nodeAddress)
                .With("Tags", tags)
                .With("TreeId", treeId);
        } else {
            auto& currentDescriptor = it->second;
            if (treeId != currentDescriptor.TreeId) {
                OnNodeChangedPoolTree(IdToTree_, nodeId, treeId);
            }

            currentDescriptor.Tags = tags;
            currentDescriptor.Address = nodeAddress;

            YT_TLOG_INFO("Node was updated at scheduler")
                .With("NodeId", nodeId)
                .With("Address", nodeAddress)
                .With("Tags", tags)
                .With("TreeId", treeId);
        }

        ProcessNodesWithoutPoolTreeAlert();
    }

    void UpdateNodesOnChangedTrees(
        const TPoolTreeMap& newIdToTree,
        const THashSet<std::string> treeIdsToAdd,
        const THashSet<std::string> treeIdsToRemove)
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        for (const auto& treeId : treeIdsToAdd) {
            EmplaceOrCrash(NodeIdsPerTree_, treeId, TNodeIdSet{});
        }

        // NB(eshcherbin): |OnNodeChangedPoolTree| requires both trees to be present in |NodeIdsPerTree_|.
        // This is why we add new trees before this cycle and remove old trees after it.
        for (const auto& [nodeId, descriptor] : NodeIdToDescriptor_) {
            std::optional<std::string> newTreeId;
            for (const auto& [treeId, tree] : newIdToTree) {
                if (tree->GetNodeTagFilter().CanSchedule(descriptor.Tags)) {
                    YT_VERIFY(!newTreeId);
                    newTreeId = treeId;
                }
            }
            if (newTreeId) {
                NodeIdsWithoutTree_.erase(nodeId);
            } else {
                NodeIdsWithoutTree_.insert(nodeId);
            }
            if (newTreeId != descriptor.TreeId) {
                OnNodeChangedPoolTree(newIdToTree, nodeId, newTreeId);
            }
        }

        for (const auto& treeId : treeIdsToRemove) {
            const auto& treeNodeIds = GetOrCrash(NodeIdsPerTree_, treeId);
            YT_VERIFY(treeNodeIds.empty());
            NodeIdsPerTree_.erase(treeId);

            for (const auto& [alertType, _] : GetSchedulerTreeAlertDescriptors()) {
                TreeAlerts_[alertType].erase(treeId);
            }
        }

        ProcessNodesWithoutPoolTreeAlert();
    }

    void OnNodeChangedPoolTree(
        const TPoolTreeMap& idToTree,
        TNodeId nodeId,
        const std::optional<std::string>& newTreeId)
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        auto it = NodeIdToDescriptor_.find(nodeId);
        YT_VERIFY(it != NodeIdToDescriptor_.end());

        auto& currentDescriptor = it->second;
        YT_VERIFY(newTreeId != currentDescriptor.TreeId);

        YT_TLOG_INFO("Node has changed pool tree")
            .With("NodeId", nodeId)
            .With("Address", currentDescriptor.Address)
            .With("OldTreeId", currentDescriptor.TreeId)
            .With("NewTreeId", newTreeId);

        if (auto oldTreeId = currentDescriptor.TreeId) {
            const auto& oldTree = GetOrCrash(IdToTree_, *oldTreeId);
            UnregisterNodeInTree(oldTree, nodeId);
        }
        if (newTreeId) {
            const auto& newTree = GetOrCrash(idToTree, *newTreeId);
            RegisterNodeInTree(newTree, nodeId, currentDescriptor.Address);
        }

        currentDescriptor.TreeId = newTreeId;

        Host_->AbortAllocationsAtNode(nodeId, EAbortReason::NodePoolTreeChanged);
    }

    void ProcessNodesWithoutPoolTreeAlert()
    {
        if (NodeIdsWithoutTree_.empty()) {
            Host_->SetSchedulerAlert(ESchedulerAlertType::NodesWithoutPoolTree, TError());
            return;
        }

        std::vector<std::string> nodeAddresses;
        int nodeCount = 0;
        bool truncated = false;
        for (auto nodeId : NodeIdsWithoutTree_) {
            ++nodeCount;
            if (nodeCount > MaxNodesWithoutPoolTreeToAlert) {
                truncated = true;
                break;
            }

            nodeAddresses.push_back(GetOrCrash(NodeIdToDescriptor_, nodeId).Address);
        }

        Host_->SetSchedulerAlert(
            ESchedulerAlertType::NodesWithoutPoolTree,
            TError("Found nodes that do not match any pool tree")
                .With("node_addresses", nodeAddresses)
                .With("truncated", truncated)
                .With("node_count", NodeIdsWithoutTree_.size()));
    }

    void BuildTreeOrchid(
        const IPoolTreePtr& tree,
        TFluentMap fluent)
    {
        const auto& nodeIds = NodeIdsPerTree_[tree->GetId()];
        fluent
            .Item("user_to_ephemeral_pools").Do(BIND(&IPoolTree::BuildUserToEphemeralPoolsInDefaultPool, tree))
            .Item("config").Value(tree->GetConfig())
            .Item("resource_limits").Value(Host_->GetResourceLimits(tree->GetNodeTagFilter()))
            .Item("resource_usage").Value(Host_->GetResourceUsage(tree->GetNodeTagFilter()))
            .Item("node_count").Value(std::ssize(nodeIds))
            .Item("node_addresses").BeginList()
                .DoFor(nodeIds, [&] (TFluentList fluent, TNodeId nodeId) {
                    fluent
                        .Item().Value(GetOrCrash(NodeIdToDescriptor_, nodeId).Address);
                })
            .EndList()
            // This part is asynchronous.
            .Item("fair_share_info").BeginMap()
                .Do(BIND(&IPoolTree::BuildFairShareInfo, tree))
            .EndMap();
    }

    virtual void DoBuildResourceMeteringAt(TInstant now)
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        TMeteringMap newStatistics;

        auto snapshot = TreeSetSnapshot_.Acquire();
        if (!snapshot) {
            // It usually means that scheduler just started and tree snapshots have not been built yet.
            return;
        }

        for (const auto& tree : snapshot->Trees()) {
            TMeteringMap newStatisticsPerTree;
            THashMap<std::string, std::string> customMeteringTags;
            tree->BuildResourceMetering(&newStatisticsPerTree, &customMeteringTags);

            for (auto& [key, value] : newStatisticsPerTree) {
                auto it = MeteringStatistics_.find(key);
                // NB: We are going to have some accumulated values for metering.
                if (it != MeteringStatistics_.end()) {
                    TMeteringStatistics delta(
                        value.StrongGuaranteeResources(),
                        value.ResourceFlow(),
                        value.BurstGuaranteeResources(),
                        value.AllocatedResources(),
                        value.AccumulatedResourceUsage());
                    Host_->LogResourceMetering(
                        key,
                        delta,
                        customMeteringTags,
                        ConnectionTime_,
                        LastMeteringStatisticsUpdateTime_,
                        now);
                } else {
                    Host_->LogResourceMetering(
                        key,
                        value,
                        customMeteringTags,
                        ConnectionTime_,
                        LastMeteringStatisticsUpdateTime_,
                        now);
                }
                newStatistics.emplace(std::move(key), std::move(value));
            }
        }

        LastMeteringStatisticsUpdateTime_ = now;
        MeteringStatistics_.swap(newStatistics);

        try {
            WaitFor(Host_->UpdateLastMeteringLogTime(now))
                .ThrowOnError();
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to update last metering log time")
                .With(ex);
        }
    }

    void InitPersistentState(const TPersistentStrategyStatePtr& persistentStrategyState) override
    {
        YT_VERIFY(!Initialized_);
        YT_VERIFY(persistentStrategyState);

        YT_TLOG_INFO("Initializing persistent strategy state")
            .With("PersistentStrategyState", ConvertToYsonString(persistentStrategyState, EYsonFormat::Text));

        for (const auto& [treeId, tree] : IdToTree_) {
            auto stateIt = persistentStrategyState->TreeStates.find(treeId);
            auto treeState = stateIt != persistentStrategyState->TreeStates.end()
                ? stateIt->second
                : New<TPersistentTreeState>();
            tree->InitPersistentState(treeState);
        }

        for (const auto& [treeId, treeState] : persistentStrategyState->TreeStates) {
            YT_TLOG_INFO_UNLESS(IdToTree_.contains(treeId), "Unknown pool tree, skipping its persistent state")
                .With("TreeId", treeId)
                .With("PersistentState", ConvertToYsonString(treeState, EYsonFormat::Text));
        }

        Initialized_ = true;
    }

    // TODO(renadeen): we should move tagFilter to resourceLimits map into tree orchid and remove this method.
    TJobResourcesByTagFilter GetResourceLimitsByTagFilter() override
    {
        YT_ASSERT_INVOKERS_AFFINITY(FeasibleInvokers_);

        TJobResourcesByTagFilter result;
        for (const auto& [_, tree] : IdToTree_) {
            for (const auto& [tagFilter, resourceLimits] : tree->GetResourceLimitsByTagFilter()) {
                result.emplace(tagFilter, resourceLimits);
            }
        }

        return result;
    }

    class TPoolTreeService
        : public TVirtualMapBase
    {
    public:
        explicit TPoolTreeService(TIntrusivePtr<TStrategy> strategy)
            : Strategy_{std::move(strategy)}
        { }

    private:
        const TIntrusivePtr<TStrategy> Strategy_;

        i64 GetSize() const final
        {
            YT_ASSERT_INVOKERS_AFFINITY(Strategy_->FeasibleInvokers_);
            return std::ssize(Strategy_->IdToTree_);
        }

        std::vector<std::string> GetKeys(const i64 limit) const final
        {
            YT_ASSERT_INVOKERS_AFFINITY(Strategy_->FeasibleInvokers_);

            std::vector<std::string> keys;
            keys.reserve(std::min(limit, std::ssize(Strategy_->IdToTree_)));
            for (const auto& [id, tree] : Strategy_->IdToTree_) {
                if (std::ssize(keys) >= limit) {
                    break;
                }
                keys.push_back(id);
            }

            return keys;
        }

        IYPathServicePtr FindItemService(const std::string& treeId) const final
        {
            YT_ASSERT_INVOKERS_AFFINITY(Strategy_->FeasibleInvokers_);

            const auto it = Strategy_->IdToTree_.find(treeId);
            if (it == std::cend(Strategy_->IdToTree_)) {
                return nullptr;
            }

            const auto& tree = it->second;
            return tree->GetOrchidService();
        }
  };

    class TNodeHeartbeatStrategyProxy
        : public INodeHeartbeatStrategyProxy
    {
    public:
        TNodeHeartbeatStrategyProxy(
            TNodeId nodeId,
            TStrategyConfigPtr config,
            IPoolTreePtr tree,
            TMatchingTreeCookie cookie)
            : NodeId_(nodeId)
            , Config_(std::move(config))
            , Tree_(std::move(tree))
            , Cookie_(cookie)
        { }

        TFuture<void> ProcessSchedulingHeartbeat(
            const NPolicy::ISchedulingHeartbeatContextPtr& schedulingHeartbeatContext,
            bool skipScheduleAllocations) override
        {
            if (Tree_) {
                return Tree_->ProcessSchedulingHeartbeat(schedulingHeartbeatContext, skipScheduleAllocations);
            }
            return OKFuture;
        }

        int GetSchedulingHeartbeatComplexity() const override
        {
            return Tree_ ? Tree_->GetSchedulingHeartbeatComplexity() : 0;
        }

        NLogging::TLoggingTagList BuildSchedulingAttributeTags(
            const NPolicy::ISchedulingHeartbeatContextPtr& schedulingHeartbeatContext) const override
        {
            return Tree_
                ? Tree_->BuildSchedulingAttributeTagsForNode(schedulingHeartbeatContext, NodeId_)
                : NLogging::TLoggingTagList();
        }

        NLogging::TLoggingTagList BuildSchedulingAttributeTagsForOngoingAllocations(
            const std::vector<TAllocationPtr>& allocations,
            TInstant now) const override
        {
            return Tree_
                ? Tree_->BuildSchedulingAttributeTagsForOngoingAllocations(allocations, now)
                : NLogging::TLoggingTagList();
        }

        TMatchingTreeCookie GetMatchingTreeCookie() const override
        {
            return Cookie_;
        }

        bool HasMatchingTree() const override
        {
            return static_cast<bool>(Tree_);
        }

        std::optional<std::string> GetMaybeTreeId() const override
        {
            if (!Tree_) {
                return std::nullopt;
            }

            return {Tree_->GetId()};
        }

        TJobResources GetMinSpareResourcesForScheduling() const override
        {
            if (Tree_) {
                // NB: Store the config in a local variable to keep it alive while
                // |minSpareResourcesConfig| (which references its field) is used.
                auto treeConfig = Tree_->GetSnapshottedConfig();
                if (const auto& minSpareResourcesConfig = treeConfig->MinSpareAllocationResourcesOnNode) {
                    return ToJobResources(minSpareResourcesConfig, TJobResources());
                }
            }

            return Config_->MinSpareAllocationResourcesOnNode
                ? ToJobResources(Config_->MinSpareAllocationResourcesOnNode, TJobResources())
                : TJobResources();
        }

    private:
        const TNodeId NodeId_;
        const TStrategyConfigPtr Config_;
        const IPoolTreePtr Tree_;
        const TMatchingTreeCookie Cookie_;
    };
};

////////////////////////////////////////////////////////////////////////////////

IStrategyPtr CreateStrategy(
    TStrategyConfigPtr config,
    IStrategyHost* host,
    std::vector<IInvokerPtr> feasibleInvokers)
{
    return New<TStrategy>(std::move(config), host, std::move(feasibleInvokers));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NScheduler::NStrategy
