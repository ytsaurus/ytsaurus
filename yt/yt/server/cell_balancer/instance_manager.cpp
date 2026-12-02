#include "instance_manager.h"

#include "allocator_adapter.h"
#include "config.h"
#include "cypress_bindings.h"
#include "input_state.h"
#include "mutations.h"
#include "pod_id_helpers.h"
#include "spare_instances.h"

namespace NYT::NCellBalancer {

using namespace NBundleControllerClient;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

void AnnotateNewInstances(
    const TSchedulerInputState& input,
    IAllocatorAdapter* adapter,
    TSchedulerMutations* mutations)
{
    YT_VERIFY(!input.Config->HasInstanceAllocatorService);

    if (input.Zones.size() != 1) {
        mutations->AlertsToFire.push_back(TAlert{
            .Id = adapter->GetAnnotateMultipleZonesAlertId(),
            .Description = Format(
                "Cannot annotate new instances: expected exactly 1 zone, got %v",
                input.Zones.size()),
        });
        return;
    }

    const auto& [zoneName, zoneInfo] = *input.Zones.begin();
    const auto& instanceSizes = adapter->GetInstanceSizes(zoneInfo);

    if (instanceSizes.size() != 1) {
        mutations->AlertsToFire.push_back(TAlert{
            .Id = adapter->GetAnnotateMultipleSizesAlertId(),
            .Description = Format(
                "Cannot annotate new instances: expected exactly 1 instance size in zone %Qv, got %v",
                zoneName,
                instanceSizes.size()),
        });
        return;
    }

    const auto& [/*sizeName*/ _, instanceSize] = *instanceSizes.begin();
    const auto& spareBundleName = zoneInfo->SpareBundleName;

    auto guard = mutations->MakeBundleNameGuard(spareBundleName);
    adapter->AnnotateNewInstances(input, spareBundleName, instanceSize->ResourceGuarantee, mutations);
}

////////////////////////////////////////////////////////////////////////////////

bool IsAllocationFailed(const auto& requestInfo)
{
    return requestInfo->Status && requestInfo->Status->State == "FAILED";
}

bool IsAllocationCompleted(const auto& requestInfo)
{
    return requestInfo->Status && requestInfo->Status->State == "COMPLETED";
}

////////////////////////////////////////////////////////////////////////////////

TInstanceManager::TInstanceManager(
    std::string bundleName,
    const TSchedulerInputState& input,
    ISpareInstanceAllocatorPtr spareInstanceAllocator,
    IAllocatorAdapter* adapter,
    TSchedulerMutations* mutations)
    : BundleName_(std::move(bundleName))
    , Input_(input)
    , SpareInstanceAllocator_(std::move(spareInstanceAllocator))
    , Adapter_(adapter)
    , Mutations_(mutations)
    , Logger(BundleControllerLogger().WithTag("Bundle", BundleName_))
{ }

void TInstanceManager::ManageInstances()
{
    ProcessExistingAllocations();
    ProcessExistingDeallocations();

    const auto& bundleInfo = GetOrCrash(Input_.Bundles, BundleName_);
    YT_VERIFY(bundleInfo->EnableBundleController);

    auto zoneIt = Input_.Zones.find(bundleInfo->Zone);

    if (zoneIt == Input_.Zones.end()) {
        YT_TLOG_WARNING("Cannot locate zone for bundle")
            .With("Zone", bundleInfo->Zone);

        Mutations_->AlertsToFire.push_back(TAlert{
            .Id = "can_not_find_zone_for_bundle",
            .BundleName = BundleName_,
            .Description = Format("Cannot locate zone %v for bundle %v.", bundleInfo->Zone, BundleName_)
        });
        return;
    }

    const auto& [zoneName, zoneInfo] = *zoneIt;
    for (const auto& [dataCenterName, _] : zoneInfo->DataCenters) {
        auto disruptionIt = Input_.DataCenterDisruptionStatuses.find(std::pair(zoneName, dataCenterName));
        if (disruptionIt != Input_.DataCenterDisruptionStatuses.end() &&
            Adapter_->IsDataCenterDisrupted(disruptionIt->second))
        {
            YT_TLOG_WARNING("Instance management skipped for bundle due to zone unhealthy state")
                .With("Zone", zoneName)
                .With("DataCenter", dataCenterName)
                .With("InstanceType", Adapter_->GetInstanceType());

            Mutations_->AlertsToFire.push_back(TAlert{
                .Id = "zone_is_disrupted",
                .BundleName = BundleName_,
                .DataCenter = dataCenterName,
                .Description = Format("Zone %Qv is disrupted. Disabling all %v allocations within %Qv.",
                    zoneName,
                    Adapter_->GetHumanReadableInstanceType(),
                    dataCenterName),
            });
            continue;
        }

        InitNewAllocations(zoneName, dataCenterName);
        InitNewDeallocations(zoneName, dataCenterName);
    }
}

bool TInstanceManager::IsResourceQuotaExceeded(const TInstanceResourcesPtr& usage, const TInstanceResourcesPtr& quota)
{
    YT_VERIFY(usage);
    YT_VERIFY(quota);

    // In order to support clusters without network limits enabled
    // we check network quotas only if they are explicitly set for bundle.
    if (quota->NetBytes && usage->NetBytes.value_or(0) > *quota->NetBytes) {
        return true;
    }

    return usage->Vcpu > quota->Vcpu || usage->Memory > quota->Memory;
}

int TInstanceManager::GetAllocationCountInDataCenter(
    const TIndexedEntries<TAllocationRequestState>& allocationsState,
    const std::string& dataCenterName)
{
    return std::count_if(allocationsState.begin(), allocationsState.end(), [&] (const auto& record) {
        return record.second->DataCenter.value_or(DefaultDataCenterName) == dataCenterName;
    });
}

bool TInstanceManager::CheckInstanceCountLimitReached(
    const std::string& zoneName,
    const std::string& dataCenterName,
    const TZoneInfoPtr& zoneInfo)
{
    if (Adapter_->IsInstanceCountLimitReached(zoneName, dataCenterName, zoneInfo, Input_)) {
        YT_TLOG_WARNING("Instance count limit reached")
            .With("DataCenter", dataCenterName)
            .With("InstanceType", Adapter_->GetInstanceType());

        Mutations_->AlertsToFire.push_back(TAlert{
            .Id = "zone_instance_limit_reached",
            .BundleName = BundleName_,
            .DataCenter = dataCenterName,
            .Description = Format("Cannot allocate new %v at zone %v for bundle %v.",
                Adapter_->GetInstanceType(), zoneName, BundleName_)
        });
        return true;
    }

    return false;
}

bool TInstanceManager::CheckResourceQuotaExceeded(const std::string& dataCenterName)
{
    auto it = Input_.BundleResourceQuotaPerDataCenter.find(BundleName_);
    if (it == Input_.BundleResourceQuotaPerDataCenter.end()) {
        return false;
    }

    auto resourceQuota = GetOrDefault(it->second, dataCenterName);
    if (!resourceQuota) {
        resourceQuota = New<TInstanceResources>();
        resourceQuota->Vcpu = 0;
        resourceQuota->Memory = 0;
        resourceQuota->NetBytes = 0;
    }

    const auto& resourceUsage = GetOrCrash(
        GetOrCrash(Input_.BundleResourceTargetPerDataCenter, BundleName_),
        dataCenterName);

    if (IsResourceQuotaExceeded(resourceUsage, resourceQuota)) {
        YT_TLOG_WARNING("Bundle resource usage exceeded quota")
            .With("DataCenter", dataCenterName)
            .WithFormat(
                "ResourceQuota",
                "{Vcpu: %v, Memory: %v, NetworkBytes: %v}",
                resourceQuota->Vcpu,
                resourceQuota->Memory,
                resourceQuota->NetBytes)
            .WithFormat(
                "ResourceUsage",
                "{Vcpu: %v, Memory: %v, NetworkBytes: %v}",
                resourceUsage->Vcpu,
                resourceUsage->Memory,
                resourceUsage->NetBytes);

        Mutations_->AlertsToFire.push_back(TAlert{
            .Id = "bundle_resource_quota_exceeded",
            .BundleName = BundleName_,
            .DataCenter = dataCenterName,
            .Description = Format("Cannot allocate new %v instance for bundle %v in data center %v. "
                "ResourceQuota: {Vcpu: %v, Memory: %v, NetworkBytes: %v}, "
                "ResourceUsage: {Vcpu: %v, Memory: %v, NetworkBytes: %v}",
                Adapter_->GetInstanceType(),
                BundleName_,
                dataCenterName,
                resourceQuota->Vcpu,
                resourceQuota->Memory,
                resourceQuota->NetBytes,
                resourceUsage->Vcpu,
                resourceUsage->Memory,
                resourceUsage->NetBytes)
        });
        return true;
    }

    return false;
}

TAllocationRequestStatePtr TInstanceManager::DoCreateAllocationRequest(
    const std::string& allocationId,
    const TBundleInfoPtr& bundleInfo,
    const std::string& zoneName,
    const std::string& dataCenterName,
    const TDataCenterInfoPtr& dataCenterInfo,
    const TZoneInfoPtr& zoneInfo)
{
    YT_TLOG_INFO("Init allocation for bundle")
        .With("InstanceType", Adapter_->GetInstanceType())
        .With("AllocationId", allocationId);

    auto spec = New<TAllocationRequestSpec>();
    spec->YPCluster = dataCenterInfo->YPCluster;

    spec->NannyService = Adapter_->GetNannyService(dataCenterInfo);
    *spec->ResourceRequest = *Adapter_->GetResourceGuarantee(bundleInfo);
    spec->InstanceRole = Adapter_->GetInstanceRole();
    spec->HostTagFilter = Adapter_->GetHostTagFilter(bundleInfo, Input_);
    spec->PodIdTemplate = GetPodIdTemplate(
        BundleName_,
        dataCenterName,
        zoneInfo,
        Adapter_,
        Input_,
        Mutations_);

    auto request = Mutations_->NewMutation<TAllocationRequest>();
    request->Spec = spec;
    Mutations_->NewAllocations[allocationId] = request;
    auto allocationState = New<TAllocationRequestState>();
    allocationState->CreationTime = TInstant::Now();
    allocationState->PodIdTemplate = spec->PodIdTemplate;
    allocationState->Zone = zoneName;
    allocationState->DataCenter = dataCenterName;

    return allocationState;
}

void TInstanceManager::InitNewAllocations(
    const std::string& zoneName,
    const std::string& dataCenterName)
{
    const auto& bundleInfo = GetOrCrash(Input_.Bundles, BundleName_);
    const auto& zoneInfo = GetOrCrash(Input_.Zones, zoneName);
    const auto& dataCenterInfo = GetOrCrash(zoneInfo->DataCenters, dataCenterName);
    auto& allocationsState = Adapter_->AllocationsState();

    YT_VERIFY(bundleInfo->EnableBundleController);

    if (!Adapter_->IsNewAllocationAllowed(bundleInfo, dataCenterName, Input_)) {
        YT_TLOG_DEBUG("New allocation is not allowed")
            .With("DataCenter", dataCenterName)
            .With("InstanceType", Adapter_->GetInstanceType());
        return;
    }

    int aliveInstanceCount = std::ssize(Adapter_->GetAliveInstances(dataCenterName));
    int targetInstanceCount = Adapter_->GetTargetInstanceCount(bundleInfo, zoneInfo);
    int currentDataCenterAllocations = GetAllocationCountInDataCenter(allocationsState, dataCenterName);
    int instanceCountToAllocate = targetInstanceCount - aliveInstanceCount - currentDataCenterAllocations;
    int instanceCountToReallocate = GetInstanceCountToReallocate(dataCenterName);

    if (instanceCountToAllocate == 0 && instanceCountToReallocate == 0) {
        return;
    }

    YT_TLOG_DEBUG("Scheduling allocations")
        .With("DataCenter", dataCenterName)
        .With("InstanceType", Adapter_->GetInstanceType())
        .With("TargetInstanceCount", targetInstanceCount)
        .With("AliveInstanceCount", aliveInstanceCount)
        .With("PlannedAllocationCount", instanceCountToAllocate)
        .With("ExistingAllocationCount", currentDataCenterAllocations)
        .With("InstanceCountToReallocate", instanceCountToReallocate);

    if (instanceCountToAllocate > 0) {
        if (CheckInstanceCountLimitReached(bundleInfo->Zone, dataCenterName, zoneInfo)) {
            return;
        }

        if (CheckResourceQuotaExceeded(dataCenterName)) {
            return;
        }

        if (!Input_.Config->HasInstanceAllocatorService) {
            int freeSpareCount = SpareInstanceAllocator_->GetFreeInstanceCount(zoneName, dataCenterName);
            if (freeSpareCount < instanceCountToAllocate) {
                YT_TLOG_DEBUG("Not enough spare instances to fulfill all allocations, capping")
                    .With("DataCenter", dataCenterName)
                    .With("InstanceType", Adapter_->GetInstanceType())
                    .With("Requested", instanceCountToAllocate)
                    .With("Available", freeSpareCount);
                instanceCountToAllocate = freeSpareCount;

                Mutations_->AlertsToFire.push_back(TAlert{
                    .Id = "no_spare_instances_available",
                    .BundleName = BundleName_,
                    .DataCenter = dataCenterName,
                    .Description = Format("No spare instances of type %v are available for allocation",
                        Adapter_->GetHumanReadableInstanceType()),
                });
            }
        }
    }

    if (instanceCountToAllocate == 0) {
        instanceCountToAllocate = std::min(
            instanceCountToReallocate,
            Input_.Config->ReallocateInstanceBudget);
    }

    for (int i = 0; i < instanceCountToAllocate; ++i) {
        auto allocationId = ToString(TGuid::Create());
        auto allocation = DoCreateAllocationRequest(
            allocationId,
            bundleInfo,
            zoneName,
            dataCenterName,
            dataCenterInfo,
            zoneInfo);

        allocationsState[allocationId] = std::move(allocation);
    }
}

int TInstanceManager::GetInstanceCountToReallocate(const std::string& dataCenterName)
{
    const auto& bundleInfo = GetOrCrash(Input_.Bundles, BundleName_);
    const auto& targetResource = Adapter_->GetResourceGuarantee(bundleInfo);

    int count = 0;

    for (const auto& instanceName : Adapter_->GetAliveInstances(dataCenterName)) {
        const auto& instanceInfo = Adapter_->GetInstanceInfo(instanceName, Input_);
        const auto& instanceResource = instanceInfo->BundleControllerAnnotations->Resource;

        if (*instanceResource != *targetResource) {
            YT_TLOG_WARNING("Instance resource is outdated")
                .With("InstanceName", instanceName)
                .With("InstanceResource", ConvertToYsonString(instanceResource, EYsonFormat::Text))
                .With("TargetResource", ConvertToYsonString(targetResource, EYsonFormat::Text));

            ++count;
            continue;
        }

        if (!instanceInfo->CmsMaintenanceRequests.empty()) {
            YT_TLOG_WARNING("Instance is requested for maintenance")
                .With("InstanceName", instanceName)
                .With("CmsMaintenanceRequests", ConvertToYsonString(instanceInfo->CmsMaintenanceRequests, EYsonFormat::Text));

            ++count;
            continue;
        }
    }

    return count;
}

std::string TInstanceManager::GetPodIdTemplate(
    const std::string& bundleName,
    const std::string& dataCenterName,
    const TZoneInfoPtr& zoneInfo,
    IAllocatorAdapter* adapter,
    const TSchedulerInputState& input,
    TSchedulerMutations* mutations)
{
    std::vector<std::string> knownPodIds;
    for (const auto& instanceName : adapter->GetInstances(dataCenterName)) {
        const auto& instanceInfo = adapter->GetInstanceInfo(instanceName, input);
        knownPodIds.push_back(GetPodIdForInstance(instanceInfo->CypressAnnotations, instanceName));
    }

    for (const auto& [allocationId, state] : adapter->AllocationsState()) {
        if (state->DataCenter.value_or(DefaultDataCenterName) != dataCenterName) {
            continue;
        }

        if (state->PodIdTemplate.empty()) {
            YT_TLOG_WARNING("Empty PodIdTemplate found in allocation state")
                .With("AllocationId", allocationId)
                .With("InstanceType", adapter->GetInstanceType());

            mutations->AlertsToFire.push_back(TAlert{
                    .Id = "unexpected_pod_id",
                    .BundleName = bundleName,
                    .Description = Format("Allocation request %v for bundle %v has empty pod_id",
                        allocationId, bundleName),
                });
        }

        knownPodIds.push_back(state->PodIdTemplate);
    }

    auto addStuckPodIds = [&] (const auto& stuckAllocations) {
        for (const auto& [_, allocation] : stuckAllocations) {
            if (allocation->BundleName == bundleName &&
                allocation->InstanceType == adapter->GetInstanceType() &&
                allocation->AllocationState->DataCenter.value_or(DefaultDataCenterName) == dataCenterName)
            {
                knownPodIds.push_back(allocation->AllocationState->PodIdTemplate);
            }
        }
    };

    addStuckPodIds(input.StuckAllocations);
    addStuckPodIds(mutations->NewStuckAllocations);

    for (const auto& [id, state] : adapter->DeallocationsState()) {
        auto deallocationRequest = GetOrDefault(input.DeallocationRequests, id, nullptr);
        if (deallocationRequest) {
            knownPodIds.push_back(deallocationRequest->Spec->PodId);
            continue;
        }

        auto instanceInfo = adapter->FindInstanceInfo(state->InstanceName, input);
        if (instanceInfo) {
            knownPodIds.push_back(GetPodIdForInstance(instanceInfo->CypressAnnotations, state->InstanceName));
            continue;
        }

        // Neither deallocation request nor instance info found, so it probably can be ignored here.
    }

    auto clusterShortName = input.Config->Cluster;
    if (zoneInfo->ShortName && !zoneInfo->ShortName->empty()) {
        clusterShortName = *zoneInfo->ShortName;
    }

    auto instanceIndex = FindNextInstanceId(
        knownPodIds,
        clusterShortName,
        adapter->GetInstanceType());

    auto bundleShortName = GetOrCrash(input.BundleToShortName, bundleName);

    return GetInstancePodIdTemplate(
        clusterShortName,
        bundleShortName,
        adapter->GetInstanceType(),
        instanceIndex);
}

bool TInstanceManager::ProcessAllocation(
    const std::string& allocationId,
    const TAllocationRequestStatePtr& allocationState,
    int* cancellableBudget)
{
    auto it = Input_.AllocationRequests.find(allocationId);
    if (it == Input_.AllocationRequests.end()) {
        YT_TLOG_WARNING("Cannot find allocation")
            .With("AllocationId", allocationId)
            .With("InstanceType", Adapter_->GetInstanceType());

        Mutations_->AlertsToFire.push_back(TAlert{
            .Id = "can_not_find_allocation_request",
            .BundleName = BundleName_,
            .Description = Format("Allocation request %v "
                "found in bundle state, but is absent in hulk allocations.",
                allocationId),
        });

        // It is better to keep this allocation, otherwise there is a chance to
        // create create unbounded amount of new instances.
        return true;
    }

    const auto& allocationInfo = it->second;
    const auto& bundleInfo = GetOrCrash(Input_.Bundles, BundleName_);
    auto zoneName = allocationState->Zone.value_or(bundleInfo->Zone);

    if (IsAllocationFailed(allocationInfo)) {
        YT_TLOG_WARNING("Allocation failed")
            .With("AllocationId", allocationId)
            .With("InstanceType", Adapter_->GetInstanceType());

        Mutations_->AlertsToFire.push_back(TAlert{
            .Id = "instance_allocation_failed",
            .BundleName = BundleName_,
            .DataCenter = allocationState->DataCenter,
            .Description = Format("Allocation request %v has failed.",
                allocationId),
        });

        return true;
    }

    auto allocationAge = TInstant::Now() - allocationState->CreationTime;
    if (allocationAge > Input_.Config->HulkRequestTimeout) {
        YT_TLOG_WARNING("Allocation request is stuck")
            .With("AllocationId", allocationId)
            .With("AllocationAge", allocationAge)
            .With("Threshold", Input_.Config->HulkRequestTimeout);

        int stuckAllocationCount = std::ssize(Input_.StuckAllocations) + std::ssize(Mutations_->NewStuckAllocations);
        bool shouldArchive = Input_.Config->HasInstanceAllocatorService &&
            stuckAllocationCount < Input_.DynamicConfig->MaxStuckAllocationsToRetry;

        Mutations_->AlertsToFire.push_back(TAlert{
            .Id = "stuck_instance_allocation",
            .BundleName = shouldArchive ? BundleName_ + ":archived" : BundleName_,
            .DataCenter = allocationState->DataCenter,
            .Description = Format("Found stuck allocation %v with age %v which is more than threshold %v",
                allocationId,
                allocationAge,
                Input_.Config->HulkRequestTimeout),
        });

        if (shouldArchive) {
            auto stuckAllocation = New<TStuckAllocation>();
            stuckAllocation->BundleName = BundleName_;
            stuckAllocation->InstanceType = Adapter_->GetInstanceType();
            stuckAllocation->AllocationState = allocationState;
            EmplaceOrCrash(Mutations_->NewStuckAllocations, allocationId, std::move(stuckAllocation));

            YT_TLOG_INFO("Moved allocation to shared stuck allocations")
                .With("AllocationId", allocationId)
                .With("InstanceType", Adapter_->GetInstanceType())
                .With("StuckAllocationCount", stuckAllocationCount + 1);

            return false;
        }
    }

    auto instanceName = LocateAllocatedInstance(allocationInfo, Input_);

    if (!instanceName.empty()) {
        const auto& dataCenterName = allocationState->DataCenter.value_or(DefaultDataCenterName);

        if (Adapter_->EnsureAllocatedInstanceTagsSet(
            instanceName,
            BundleName_,
            zoneName,
            dataCenterName,
            allocationInfo,
            Input_,
            Mutations_))
        {
            YT_TLOG_INFO("Instance allocation completed")
                .With("InstanceName", instanceName)
                .With("AllocationId", allocationId);

            if (!Input_.Config->HasInstanceAllocatorService) {
                Mutations_->CompletedAllocations.insert(Mutations_->WrapMutation(allocationId));
            }
            return false;
        }

        auto instanceInfo = Adapter_->FindInstanceInfo(instanceName, Input_);
        bool online = instanceInfo && instanceInfo->IsOnline();
        if (!Input_.Config->HasInstanceAllocatorService && !online) {
            // Withdraw allocated instance and pick a new one. This one will be "deallocated" later.
            YT_TLOG_DEBUG("Instance allocated from spare is offline, will pick a new one")
                .With("InstanceName", instanceName)
                .With("AllocationId", allocationId);
            allocationInfo->Status->NodeId.clear();
        }
    }

    if (!Input_.Config->HasInstanceAllocatorService && allocationInfo->Status->NodeId.empty()) {
        // Cancel this allocation if we have more pending unassigned allocations
        // than are actually needed (e.g. bundle nodes came back online).
        if (*cancellableBudget > 0) {
            YT_TLOG_INFO("Cancelling allocation request since it is no longer needed")
                .With("AllocationId", allocationId)
                .With("CancellableBudget", *cancellableBudget);
            Mutations_->CompletedAllocations.insert(Mutations_->WrapMutation(allocationId));
            --*cancellableBudget;
            return false;
        }

        CompleteExistingAllocationWithoutInstanceAllocatorService(
            allocationId,
            allocationInfo,
            BundleName_,
            Adapter_,
            SpareInstanceAllocator_,
            Input_,
            Mutations_);
        return true;
    }

    YT_TLOG_DEBUG("Tracking existing allocation")
        .With("AllocationId", allocationId)
        .With("InstanceName", instanceName);

    return true;
}

void TInstanceManager::ProcessExistingAllocations()
{
    auto& allocations = Adapter_->AllocationsState();
    TIndexedEntries<TAllocationRequestState> aliveAllocations;

    // Compute how many unassigned allocations can be cancelled because they are
    // no longer needed. This happens when bundle nodes come back online after
    // being offline, making previously created allocations redundant.
    int cancellableBudget = 0;
    if (!Input_.Config->HasInstanceAllocatorService) {
        const auto& bundleInfo = GetOrCrash(Input_.Bundles, BundleName_);
        const auto& zoneInfo = GetOrCrash(Input_.Zones, bundleInfo->Zone);
        YT_VERIFY(std::ssize(zoneInfo->DataCenters) == 1);
        const auto& dataCenterName = zoneInfo->DataCenters.begin()->first;

        int aliveInstanceCount = std::ssize(Adapter_->GetAliveInstances(dataCenterName));
        int targetInstanceCount = Adapter_->GetTargetInstanceCount(bundleInfo, zoneInfo);
        int instanceCountToReallocate = GetInstanceCountToReallocate(dataCenterName);

        int unassignedAllocations = 0;
        for (const auto& [allocationId, allocationState] : allocations) {
            auto it = Input_.AllocationRequests.find(allocationId);
            if (it != Input_.AllocationRequests.end() && it->second->Status->NodeId.empty()) {
                ++unassignedAllocations;
            }
        }

        int neededAllocations = std::max(0, targetInstanceCount - aliveInstanceCount) + instanceCountToReallocate;
        cancellableBudget = std::max(0, unassignedAllocations - neededAllocations);

        YT_TLOG_DEBUG_IF(cancellableBudget > 0, "Computed cancellable allocation budget")
            .With("AliveInstanceCount", aliveInstanceCount)
            .With("TargetInstanceCount", targetInstanceCount)
            .With("InstanceCountToReallocate", instanceCountToReallocate)
            .With("UnassignedAllocations", unassignedAllocations)
            .With("NeededAllocations", neededAllocations)
            .With("CancellableBudget", cancellableBudget);
    }

    for (const auto& [allocationId, allocationState] : allocations) {
        if (ProcessAllocation(allocationId, allocationState, &cancellableBudget)) {
            aliveAllocations[allocationId] = allocationState;
        }
    }

    allocations = std::move(aliveAllocations);
}

void TInstanceManager::CompleteExistingAllocationWithoutInstanceAllocatorService(
    const std::string& allocationId,
    const auto& allocationInfo,
    const std::string& bundleName,
    IAllocatorAdapter* adapter,
    ISpareInstanceAllocatorPtr spareInstances,
    const TSchedulerInputState& input,
    TSchedulerMutations* mutations)
{
    YT_TLOG_DEBUG("Instance allocator service is disabled, allocating instance from spare")
        .With("AllocationId", allocationId)
        .With("InstanceType", adapter->GetInstanceType());

    const auto& bundleInfo = GetOrCrash(input.Bundles, bundleName);
    const auto& zoneName = bundleInfo->Zone;
    const auto& zoneInfo = GetOrCrash(input.Zones, zoneName);
    // Available for 1-dc clusters only.
    YT_VERIFY(std::ssize(zoneInfo->DataCenters) == 1);
    const auto& dataCenterName = zoneInfo->DataCenters.begin()->first;
    auto spareBundleName = zoneInfo->SpareBundleName;

    if (!spareInstances->HasInstances(zoneName, dataCenterName)) {
        YT_TLOG_WARNING("No spare instances available for bundle")
            .With("AllocationId", allocationId)
            .With("InstanceType", adapter->GetInstanceType());

        mutations->AlertsToFire.push_back(TAlert{
            .Id = "no_spare_instances_available",
            .BundleName = bundleName,
            .DataCenter = dataCenterName,
            .Description = Format("No spare instances of type %v are available for allocation request %v",
                adapter->GetInstanceType(),
                allocationId),
        });

        return;
    }

    auto instanceName = spareInstances->Allocate(zoneName, dataCenterName, bundleName);

    YT_TLOG_INFO("Allocating instance from spare")
        .With("AllocationId", allocationId)
        .With("InstanceType", adapter->GetInstanceType())
        .With("InstanceName", instanceName);

    const auto& instanceInfo = adapter->GetInstanceInfo(instanceName, input);
    const auto& currentAnnotations = instanceInfo->BundleControllerAnnotations;
    YT_VERIFY(currentAnnotations->AllocatedForBundle == spareBundleName);
    auto newAnnotations = CloneYsonStruct(currentAnnotations);
    newAnnotations->AllocatedForBundle = bundleName;
    adapter->SetInstanceAnnotations(instanceName, newAnnotations, mutations);

    auto newAllocationStatus = New<TAllocationRequestStatus>();
    newAllocationStatus->State = "COMPLETED";
    newAllocationStatus->NodeId = instanceName;
    newAllocationStatus->PodId = "";

    YT_VERIFY(newAllocationStatus->NodeId == instanceName);

    auto newAllocationInfo = CloneYsonStruct(allocationInfo);
    newAllocationInfo->Status = newAllocationStatus;
    mutations->ChangedAllocations[allocationId] = newAllocationInfo;
}

bool TInstanceManager::ReturnToBundleBalancer(
    const std::string& bundleName,
    IAllocatorAdapter* adapter,
    const std::string& deallocationId,
    const TDeallocationRequestStatePtr& deallocationState,
    const TSchedulerInputState& input,
    TSchedulerMutations* mutations)
{
    const auto& instanceName = deallocationState->InstanceName;

    YT_TLOG_DEBUG("Tracking existing deallocation")
        .With("DeallocationId", deallocationId)
        .With("InstanceName", instanceName)
        .With("Strategy", DeallocationStrategyReturnToBB);

    if (!adapter->EnsureDeallocatedInstanceTagsSet(bundleName, instanceName, DeallocationStrategyReturnToBB, input, mutations)) {
        return true;
    }

    mutations->SetNodeDecommissioned(instanceName, false);
    mutations->ChangedNodeUserTags[instanceName] = {};

    return false;
}

bool TInstanceManager::ReturnToSpareBundle(
    const std::string& bundleName,
    IAllocatorAdapter* adapter,
    const std::string& deallocationId,
    const TDeallocationRequestStatePtr& deallocationState,
    const TSchedulerInputState& input,
    TSchedulerMutations* mutations)
{
    const auto& instanceName = deallocationState->InstanceName;
    const auto& bundleInfo = GetOrCrash(input.Bundles, bundleName);
    const auto& zoneInfo = GetOrCrash(input.Zones, bundleInfo->Zone);
    auto spareBundleName = zoneInfo->SpareBundleName;
    const auto& bundleControllerAnnotations = adapter->GetInstanceInfo(instanceName, input)->BundleControllerAnnotations;

    YT_TLOG_DEBUG("Tracking existing deallocation")
        .With("DeallocationId", deallocationId)
        .With("InstanceName", instanceName)
        .With("AllocatedFor", bundleControllerAnnotations->AllocatedForBundle)
        .With("Strategy", DeallocationStrategyReturnToSpareBundle);

    if (!adapter->EnsureDeallocatedInstanceTagsSet(
        bundleName,
        instanceName,
        DeallocationStrategyReturnToSpareBundle,
        input,
        mutations))
    {
        return true;
    }

    if (bundleControllerAnnotations->AllocatedForBundle != spareBundleName) {
        YT_VERIFY(bundleControllerAnnotations->AllocatedForBundle.empty());

        auto newAnnotations = CloneYsonStruct(bundleControllerAnnotations);
        newAnnotations->AllocatedForBundle = spareBundleName;
        adapter->SetInstanceAnnotations(instanceName, newAnnotations, mutations);

        adapter->SetDefaultSpareAttributes(instanceName, mutations);

        // Avoid race condition between initializing new deallocations and
        // marking node as node not from this bundle.
        return true;
    }

    YT_TLOG_DEBUG("Instance deallocation completed, returned to spare bundle")
        .With("DeallocationId", deallocationId)
        .With("InstanceName", instanceName);

    return false;
}

bool TInstanceManager::ProcessHulkDeallocation(
    const std::string& bundleName,
    IAllocatorAdapter* adapter,
    const std::string& deallocationId,
    const TDeallocationRequestStatePtr& deallocationState,
    const TSchedulerInputState& input,
    TSchedulerMutations* mutations)
{
    // Validating node tags
    const auto& instanceName = deallocationState->InstanceName;
    const auto& instanceInfo = adapter->GetInstanceInfo(instanceName, input);
    const auto& bundleControllerAnnotations = instanceInfo->BundleControllerAnnotations;

    if (!deallocationState->HulkRequestCreated && bundleControllerAnnotations->YPCluster.empty()) {
        mutations->AlertsToFire.push_back(TAlert{
            .Id = "invalid_instance_tags",
            .BundleName = bundleName,
            .Description = Format("Instance %v cannot be deallocated with hulk. Please check allocation tags",
                instanceName),
        });
        return true;
    }

    if (!deallocationState->HulkRequestCreated) {
        CreateHulkDeallocationRequest(deallocationId, instanceName, adapter, input, mutations);
        deallocationState->HulkRequestCreated = true;
        return true;
    }

    auto it = input.DeallocationRequests.find(deallocationId);
    if (it == input.DeallocationRequests.end()) {
        YT_TLOG_WARNING("Cannot find deallocation")
            .With("DeallocationId", deallocationId);

        mutations->AlertsToFire.push_back(TAlert{
            .Id = "can_not_find_deallocation_request",
            .BundleName = bundleName,
            .Description = Format("Deallocation request %v "
                "found in bundle state, but is absent in hulk deallocations.",
                deallocationId),
        });
        // Keep deallocation request and wait for an in duty person.
        return true;
    }

    if (IsAllocationFailed(it->second)) {
        YT_TLOG_WARNING("Deallocation failed")
            .With("DeallocationId", deallocationId)
            .With("InstanceName", instanceName)
            .With("Strategy", DeallocationStrategyHulkRequest);

        mutations->AlertsToFire.push_back(TAlert{
            .Id = "instance_deallocation_failed",
            .BundleName = bundleName,
            .DataCenter = deallocationState->DataCenter,
            .Description = Format("Deallocation request %v has failed.",
                deallocationId),
        });

        return true;
    }

    if (IsAllocationCompleted(it->second) &&
        adapter->EnsureDeallocatedInstanceTagsSet(bundleName, instanceName, DeallocationStrategyHulkRequest, input, mutations))
    {
        YT_TLOG_INFO("Instance deallocation completed")
            .With("InstanceName", instanceName)
            .With("DeallocationId", deallocationId)
            .With("Strategy", DeallocationStrategyHulkRequest);
        return false;
    }

    YT_TLOG_DEBUG("Tracking existing deallocation")
        .With("DeallocationId", deallocationId)
        .With("InstanceName", instanceName)
        .With("Strategy", DeallocationStrategyHulkRequest);
    return true;
}

// Returns false if current deallocation should not be tracked any more.
bool TInstanceManager::ProcessDeallocation(
    const std::string& deallocationId,
    const TDeallocationRequestStatePtr& deallocationState)
{
    auto deallocationAge = TInstant::Now() - deallocationState->CreationTime;
    if (deallocationAge > Input_.Config->HulkRequestTimeout) {
        YT_TLOG_WARNING("Deallocation request is stuck")
            .With("DeallocationId", deallocationId)
            .With("DeallocationAge", deallocationAge)
            .With("Threshold", Input_.Config->HulkRequestTimeout);

        Mutations_->AlertsToFire.push_back(TAlert{
            .Id = "stuck_instance_deallocation",
            .BundleName = BundleName_,
            .DataCenter = deallocationState->DataCenter,
            .Description = Format("Found stuck deallocation %v with age %v which is more than threshold %v.",
                deallocationId,
                deallocationAge,
                Input_.Config->HulkRequestTimeout),
        });
    }

    const auto& instanceName = deallocationState->InstanceName;
    if (!Adapter_->IsInstanceReadyToBeDeallocated(
        instanceName,
        deallocationId,
        deallocationAge,
        BundleName_,
        Input_,
        Mutations_))
    {
        return true;
    }

    if (deallocationState->Strategy == DeallocationStrategyHulkRequest) {
        return ProcessHulkDeallocation(BundleName_, Adapter_, deallocationId, deallocationState, Input_, Mutations_);
    } else if (deallocationState->Strategy == DeallocationStrategyReturnToBB) {
        return ReturnToBundleBalancer(BundleName_, Adapter_, deallocationId, deallocationState, Input_, Mutations_);
    } else if (deallocationState->Strategy == DeallocationStrategyReturnToSpareBundle) {
        return ReturnToSpareBundle(BundleName_, Adapter_, deallocationId, deallocationState, Input_, Mutations_);
    }

    YT_TLOG_WARNING("Unknown deallocation strategy")
        .With("DeallocationId", deallocationId)
        .With("DeallocationStrategy", deallocationState->Strategy);

    Mutations_->AlertsToFire.push_back(TAlert{
        .Id = "unknown_deallocation_strategy",
        .BundleName = BundleName_,
        .Description = Format("Unknown deallocation strategy %Qv for deallocation %v.",
            deallocationState->Strategy,
            deallocationId),
    });

    return true;
}

void TInstanceManager::ProcessExistingDeallocations()
{
    auto& deallocations = Adapter_->DeallocationsState();
    TIndexedEntries<TDeallocationRequestState> aliveDeallocations;

    for (const auto& [deallocationId, deallocationState] : deallocations) {
        if (ProcessDeallocation(deallocationId, deallocationState)) {
            aliveDeallocations[deallocationId] = deallocationState;
        }
    }

    deallocations.swap(aliveDeallocations);
}

void TInstanceManager::CreateHulkDeallocationRequest(
    const std::string& deallocationId,
    const std::string& instanceName,
    IAllocatorAdapter* adapter,
    const TSchedulerInputState& input,
    TSchedulerMutations* mutations)
{
    const auto& instanceInfo = adapter->GetInstanceInfo(instanceName, input);
    const auto& bundleControllerAnnotations = instanceInfo->BundleControllerAnnotations;
    const auto& cypressAnnotations = instanceInfo->CypressAnnotations;
    YT_VERIFY(bundleControllerAnnotations->DeallocationStrategy.empty() ||
        bundleControllerAnnotations->DeallocationStrategy == DeallocationStrategyHulkRequest);

    auto request = mutations->NewMutation<TDeallocationRequest>();
    auto& spec = request->Spec;
    spec->YPCluster = bundleControllerAnnotations->YPCluster;
    spec->PodId = GetPodIdForInstance(cypressAnnotations, instanceName);
    spec->InstanceRole = adapter->GetInstanceRole();
    mutations->NewDeallocations[deallocationId] = request;
}

void TInstanceManager::InitNewDeallocations(
    const std::string& zoneName,
    const std::string& dataCenterName)
{
    const auto& bundleInfo = GetOrCrash(Input_.Bundles, BundleName_);
    YT_VERIFY(bundleInfo->EnableBundleController);

    const auto& zoneInfo = GetOrCrash(Input_.Zones, zoneName);

    if (!Adapter_->IsNewDeallocationAllowed(bundleInfo, dataCenterName, Input_)) {
        YT_TLOG_DEBUG("New deallocation is not allowed")
            .With("DataCenter", dataCenterName)
            .With("InstanceType", Adapter_->GetInstanceType());
        return;
    }

    auto aliveInstances = Adapter_->GetAliveInstances(dataCenterName);
    auto targetInstanceCount = Adapter_->GetTargetInstanceCount(bundleInfo, zoneInfo);
    auto instanceCountToDeallocate = std::ssize(aliveInstances) - targetInstanceCount;
    auto& deallocationsState = Adapter_->DeallocationsState();

    auto offlineInstances = Adapter_->GetOfflineInstancesToDeallocate(Input_, dataCenterName);

    if (instanceCountToDeallocate <= 0 && offlineInstances.empty()) {
        return;
    }

    YT_TLOG_DEBUG("Scheduling deallocations")
        .With("DataCenter", dataCenterName)
        .With("InstanceType", Adapter_->GetInstanceType())
        .With("TargetInstanceCount", targetInstanceCount)
        .With("AliveInstanceCount", ssize(aliveInstances))
        .With("PlannedDeallocationCount", instanceCountToDeallocate)
        .With("ExistingDeallocationCount", ssize(deallocationsState))
        .With("OfflineInstancesToDeallocate", ssize(offlineInstances));

    auto instancesToRemove = Adapter_->PickInstancesToDeallocate(
        std::max<int>(0, instanceCountToDeallocate),
        dataCenterName,
        bundleInfo,
        Input_);
    std::ranges::move(offlineInstances, std::back_inserter(instancesToRemove));

    for (const auto& instanceName : instancesToRemove) {
        const auto& instanceInfo = Adapter_->GetInstanceInfo(instanceName, Input_);

        std::string deallocationId = ToString(TGuid::Create());
        auto deallocationState = New<TDeallocationRequestState>();
        deallocationState->CreationTime = TInstant::Now();
        deallocationState->InstanceName = instanceName;
        deallocationState->Zone = zoneName;
        deallocationState->DataCenter = dataCenterName;
        deallocationState->Strategy = instanceInfo->BundleControllerAnnotations->DeallocationStrategy;

        if (deallocationState->Strategy.empty()) {
            if (Input_.Config->HasInstanceAllocatorService) {
                deallocationState->Strategy = DeallocationStrategyHulkRequest;
            } else {
                deallocationState->Strategy = DeallocationStrategyReturnToSpareBundle;
            }
        }

        deallocationsState[deallocationId] = deallocationState;

        YT_TLOG_INFO("Init instance deallocation")
            .With("InstanceName", instanceName)
            .With("InstanceType", Adapter_->GetInstanceType())
            .With("DeallocationId", deallocationId)
            .With("Strategy", deallocationState->Strategy);
    }
}

std::string TInstanceManager::LocateAllocatedInstance(
    const TAllocationRequestPtr& requestInfo,
    const TSchedulerInputState& input) const
{
    if (!IsAllocationCompleted(requestInfo)) {
        return {};
    }

    if (!input.Config->HasInstanceAllocatorService && !requestInfo->Status->NodeId.empty()) {
        YT_TLOG_DEBUG("Found allocated instance")
            .With("InstanceName", requestInfo->Status->NodeId);
        return requestInfo->Status->NodeId;
    }

    const auto& podId = requestInfo->Status->PodId;
    auto it = input.PodIdToInstanceName.find(podId);
    if (it != input.PodIdToInstanceName.end()) {
        YT_TLOG_DEBUG("Found allocated instance")
            .With("PodId", it->first)
            .With("InstanceName", it->second);
        return it->second;
    }

    return {};
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellBalancer
