#include "resource_instances.h"

#include "job_balancer_common.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>

#include <yt/yt/core/misc/collection_helpers.h>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

namespace {

using TResourceInstanceIndex = THashMap<std::string, THashMap<TIncarnationId, THashMap<TResourceId, TResourceInstanceId>>>;

TResourceInstanceIndex BuildResourceInstanceIndex(const TFlowViewPtr& flowView)
{
    TResourceInstanceIndex result;
    for (const auto& [instanceId, instance] : flowView->State->ExecutionSpec->Layout->ResourceInstances) {
        EmplaceOrCrash(result[instance->WorkerAddress][instance->WorkerIncarnationId], instance->ResourceId, instanceId);
    }
    return result;
}

std::vector<TResourceInstanceId> GetDependencyInstances(
    const TPipelineSpecPtr& spec,
    const TResourceInstanceIndex& index,
    const TResourceInstancePtr& instance)
{
    const auto& ids = GetOrCrash(GetOrCrash(index, instance->WorkerAddress), instance->WorkerIncarnationId);
    std::vector<TResourceInstanceId> result;
    for (const auto& [resourceId, _] : GetOrCrash(spec->Resources, instance->ResourceId)->Dependencies) {
        if (auto it = ids.find(resourceId); it != ids.end()) {
            result.push_back(it->second);
        }
    }
    return result;
}

THashSet<TResourceInstanceId> GetJobResourceInstances(const TFlowViewPtr& flowView)
{
    const auto& layout = flowView->State->ExecutionSpec->Layout;
    const auto& spec = flowView->State->ExecutionSpec->PipelineSpec->GetValue();
    THashMap<std::string, THashMap<TIncarnationId, THashSet<TResourceId>>> requiredResources;
    for (const auto& [_, job] : layout->Jobs) {
        const auto& computation = GetOrCrash(spec->Computations, GetOrCrash(layout->Partitions, job->PartitionId)->ComputationId);
        auto& required = requiredResources[job->WorkerAddress][job->WorkerIncarnationId];
        for (const auto& [resourceId, description] : computation->RequiredResourceIds) {
            if (description->Worker) {
                required.insert(resourceId);
            }
        }
    }
    THashSet<TResourceInstanceId> result;
    for (const auto& [instanceId, instance] : layout->ResourceInstances) {
        auto worker = requiredResources.find(instance->WorkerAddress);
        if (worker == requiredResources.end()) {
            continue;
        }
        auto incarnation = worker->second.find(instance->WorkerIncarnationId);
        if (incarnation != worker->second.end() && incarnation->second.contains(instance->ResourceId)) {
            result.insert(instanceId);
        }
    }
    return result;
}

std::vector<TResourceId> ListAlwaysOnResources(const TPipelineSpecPtr& spec, const NFlow::TWorkerPtr& worker)
{
    std::vector<TResourceId> pending;
    for (const auto& [_, computation] : spec->Computations) {
        if (!NBalancer::WorkerBelongsToGroup(worker, computation->WorkerGroup)) {
            continue;
        }
        for (const auto& [resourceId, description] : computation->RequiredResourceIds) {
            if (description->Worker) {
                pending.push_back(resourceId);
            }
        }
    }
    THashSet<TResourceId> visited;
    std::vector<TResourceId> result;
    while (!pending.empty()) {
        auto resourceId = pending.back();
        pending.pop_back();
        if (!visited.insert(resourceId).second) {
            continue;
        }
        const auto& resourceSpec = GetOrCrash(spec->Resources, resourceId);
        if (resourceSpec->AlwaysOn) {
            result.push_back(resourceId);
        }
        for (const auto& [dependencyId, _] : resourceSpec->Dependencies) {
            pending.push_back(dependencyId);
        }
    }
    return result;
}

void RemoveFailedResourceInstances(const TFlowViewPtr& flowView)
{
    const auto& layout = flowView->State->ExecutionSpec->Layout;
    std::vector<TResourceInstanceId> failed;
    for (const auto& [address, status] : flowView->Feedback->WorkerStatuses) {
        auto worker = GetOrDefault(flowView->State->Workers, address);
        if (!worker || status->WorkerIncarnationId != worker->IncarnationId) {
            continue;
        }
        for (const auto& [instanceId, instanceStatus] : status->ResourceInstanceStatuses) {
            auto instance = layout->ResourceInstances.FindPtr(instanceId);
            if (instance && (*instance)->WorkerAddress == address &&
                (*instance)->WorkerIncarnationId == worker->IncarnationId &&
                instanceStatus->LoadState == EResourceLoadState::Failed)
            {
                failed.push_back(instanceId);
            }
        }
    }
    if (failed.empty()) {
        return;
    }
    auto index = BuildResourceInstanceIndex(flowView);
    const auto& spec = flowView->State->ExecutionSpec->PipelineSpec->GetValue();
    THashMap<TResourceInstanceId, std::vector<TResourceInstanceId>> dependents;
    for (const auto& [instanceId, instance] : layout->ResourceInstances) {
        for (auto dependencyId : GetDependencyInstances(spec, index, instance)) {
            dependents[dependencyId].push_back(instanceId);
        }
    }
    while (!failed.empty()) {
        auto instanceId = failed.back();
        failed.pop_back();
        if (!layout->ResourceInstances.contains(instanceId)) {
            continue;
        }
        layout->ResourceInstances.erase(instanceId);
        if (auto it = dependents.find(instanceId); it != dependents.end()) {
            failed.insert(failed.end(), it->second.begin(), it->second.end());
        }
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

THashSet<std::string> CollectWorkersWaitingForStartupResources(const TFlowViewPtr& flowView)
{
    const auto& layout = flowView->State->ExecutionSpec->Layout;
    const auto& spec = flowView->State->ExecutionSpec->PipelineSpec->GetValue();
    THashSet<std::string> result;
    for (const auto& [instanceId, instance] : layout->ResourceInstances) {
        if (!GetOrCrash(spec->Resources, instance->ResourceId)->AlwaysOn) {
            continue;
        }

        auto worker = GetOrDefault(flowView->State->Workers, instance->WorkerAddress);
        if (!worker || worker->IncarnationId != instance->WorkerIncarnationId) {
            continue;
        }

        auto status = GetOrDefault(flowView->Feedback->WorkerStatuses, instance->WorkerAddress);
        auto instanceStatus = status && status->WorkerIncarnationId == worker->IncarnationId
            ? GetOrDefault(status->ResourceInstanceStatuses, instanceId)
            : nullptr;
        if (!instanceStatus || instanceStatus->LoadState != EResourceLoadState::Loaded) {
            result.insert(instance->WorkerAddress);
        }
    }

    // Startup admission does not withdraw workers already running jobs.
    for (const auto& [_, job] : layout->Jobs) {
        auto worker = GetOrDefault(flowView->State->Workers, job->WorkerAddress);
        if (worker && worker->IncarnationId == job->WorkerIncarnationId) {
            result.erase(job->WorkerAddress);
        }
    }

    return result;
}

TResourcePreloadDependencies::TResourcePreloadDependencies(const TPipelineSpecPtr& spec)
{
    for (const auto& [resourceId, resourceSpec] : spec->Resources) {
        if (resourceSpec->PreloadRequired) {
            PreloadRequiredResources_.push_back(resourceId);
        }

        for (const auto& [dependencyId, _] : resourceSpec->Dependencies) {
            Dependents_[dependencyId].push_back(resourceId);
        }
    }
}

THashSet<TResourceId> TResourcePreloadDependencies::ComputeUnavailableResources(const THashSet<TResourceId>& desiredPreloads) const
{
    THashSet<TResourceId> unavailable;
    std::vector<TResourceId> pending;
    for (const auto& resourceId : PreloadRequiredResources_) {
        if (!desiredPreloads.contains(resourceId)) {
            unavailable.insert(resourceId);
            pending.push_back(resourceId);
        }
    }

    while (!pending.empty()) {
        auto resourceId = pending.back();
        pending.pop_back();
        if (auto it = Dependents_.find(resourceId); it != Dependents_.end()) {
            for (const auto& dependentId : it->second) {
                if (unavailable.insert(dependentId).second) {
                    pending.push_back(dependentId);
                }
            }
        }
    }

    return unavailable;
}

THashSet<TResourceId> CollectAutoAssignedResourceRoots(const TPipelineSpecPtr& spec, const NFlow::TWorkerPtr& worker)
{
    THashSet<TResourceId> roots;
    for (const auto& [_, computation] : spec->Computations) {
        if (!NBalancer::WorkerBelongsToGroup(worker, computation->WorkerGroup)) {
            continue;
        }

        for (const auto& [resourceId, description] : computation->RequiredResourceIds) {
            if (description->Worker && !GetOrCrash(spec->Resources, resourceId)->PreloadRequired) {
                roots.insert(resourceId);
            }
        }
    }

    return roots;
}

////////////////////////////////////////////////////////////////////////////////

void EnsureResourceInstances(const TFlowViewPtr& flowView)
{
    auto state = flowView->State->ExecutionSpec->PipelineState->GetValue();
    if (state != EPipelineState::Working && state != EPipelineState::Draining) {
        return;
    }
    RemoveFailedResourceInstances(flowView);
    auto jobResourceInstances = GetJobResourceInstances(flowView);
    const auto& layout = flowView->State->ExecutionSpec->Layout;
    const auto& spec = flowView->State->ExecutionSpec->PipelineSpec->GetValue();
    auto index = BuildResourceInstanceIndex(flowView);
    const TResourcePreloadDependencies preloadDependencies(spec);
    const THashSet<TResourceId> emptyPreloads;
    THashSet<std::string> workersWithJobs;
    for (const auto& [_, job] : layout->Jobs) {
        auto worker = GetOrDefault(flowView->State->Workers, job->WorkerAddress);
        if (worker && worker->IncarnationId == job->WorkerIncarnationId) {
            workersWithJobs.insert(job->WorkerAddress);
        }
    }
    THashSet<TResourceInstanceId> desired;
    for (const auto& [address, worker] : flowView->State->Workers) {
        TWorkerSpecPtr workerSpec;
        if (auto it = layout->WorkerSpecs.FindPtr(address);
            it && (!(*it)->WorkerIncarnationId || *(*it)->WorkerIncarnationId == worker->IncarnationId))
        {
            workerSpec = *it;
        }
        const auto& desiredPreloads = workerSpec ? workerSpec->PreloadResources : emptyPreloads;
        const auto unavailable = preloadDependencies.ComputeUnavailableResources(desiredPreloads);
        auto& ids = index[address][worker->IncarnationId];
        std::function<TResourceInstanceId(const TResourceId&)> ensure = [&] (const TResourceId& resourceId) -> TResourceInstanceId {
            if (auto it = ids.find(resourceId); it != ids.end()) {
                const auto instanceId = it->second;
                if (desired.insert(instanceId).second) {
                    for (const auto& [dependencyId, _] : GetOrCrash(spec->Resources, resourceId)->Dependencies) {
                        ensure(dependencyId);
                    }
                }
                return instanceId;
            }
            auto instance = New<TResourceInstance>();
            instance->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
            instance->ResourceId = resourceId;
            instance->WorkerAddress = address;
            instance->WorkerIncarnationId = worker->IncarnationId;
            ids.emplace(resourceId, instance->ResourceInstanceId);
            for (const auto& [dependencyId, _] : GetOrCrash(spec->Resources, resourceId)->Dependencies) {
                ensure(dependencyId);
            }
            layout->ResourceInstances.emplace(instance->ResourceInstanceId, instance);
            desired.insert(instance->ResourceInstanceId);
            return instance->ResourceInstanceId;
        };
        for (const auto& resourceId : CollectAutoAssignedResourceRoots(spec, worker)) {
            if (!unavailable.contains(resourceId)) {
                ensure(resourceId);
            }
        }
        for (const auto& resourceId : desiredPreloads) {
            if (!unavailable.contains(resourceId)) {
                ensure(resourceId);
            }
        }
        if (workersWithJobs.contains(address)) {
            for (const auto& resourceId : ListAlwaysOnResources(spec, worker)) {
                if (!unavailable.contains(resourceId) || ids.contains(resourceId)) {
                    ensure(resourceId);
                }
            }
        }
    }
    std::function<void(TResourceInstanceId)> keep = [&] (TResourceInstanceId instanceId) {
        if (desired.insert(instanceId).second) {
            if (auto instance = layout->ResourceInstances.FindPtr(instanceId)) {
                for (auto dependencyId : GetDependencyInstances(spec, index, *instance)) {
                    keep(dependencyId);
                }
            }
        }
    };
    for (auto instanceId : jobResourceInstances) {
        keep(instanceId);
    }
    std::vector<TResourceInstanceId> removed;
    for (const auto& [instanceId, _] : layout->ResourceInstances) {
        if (!desired.contains(instanceId)) {
            removed.push_back(instanceId);
        }
    }
    for (auto instanceId : removed) {
        layout->ResourceInstances.erase(instanceId);
    }
}

void ProjectResourceInstanceStatuses(const TFlowViewPtr& flowView)
{
    const auto& layout = flowView->State->ExecutionSpec->Layout;
    for (auto& [address, status] : flowView->Feedback->WorkerStatuses) {
        status = NYTree::CloneYsonStruct(status);
        status->ResourceStatuses.clear();
        status->PreloadedResourceStates.clear();
        auto worker = GetOrDefault(flowView->State->Workers, address);
        if (!worker || status->WorkerIncarnationId != worker->IncarnationId) {
            continue;
        }
        for (const auto& [instanceId, instanceStatus] : status->ResourceInstanceStatuses) {
            auto instance = layout->ResourceInstances.FindPtr(instanceId);
            if (!instance || (*instance)->WorkerAddress != address ||
                (*instance)->WorkerIncarnationId != worker->IncarnationId ||
                (*instance)->ResourceId != instanceStatus->ResourceId)
            {
                continue;
            }
            if (instanceStatus->LoadState == EResourceLoadState::NotLoaded) {
                continue;
            }
            status->ResourceStatuses.emplace(instanceStatus->ResourceId, instanceStatus);
            if (auto workerSpec = layout->WorkerSpecs.FindPtr(address);
                workerSpec && (*workerSpec)->PreloadResources.contains(instanceStatus->ResourceId))
            {
                if (instanceStatus->LoadState == EResourceLoadState::Loaded) {
                    status->PreloadedResourceStates.emplace(instanceStatus->ResourceId, EPreloadedResourceState::Preloaded);
                } else if (instanceStatus->LoadState == EResourceLoadState::Loading) {
                    status->PreloadedResourceStates.emplace(instanceStatus->ResourceId, EPreloadedResourceState::Preloading);
                }
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
