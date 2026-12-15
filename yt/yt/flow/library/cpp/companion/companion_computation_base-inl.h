#pragma once

#ifndef COMPANION_COMPUTATION_BASE_INL_H_
    #error "Direct inclusion of this file is not allowed, include companion_computation_base.h"
    // For the sake of sane code completion.
    #include "companion_computation_base.h"
#endif

#include <yt/yt/flow/library/cpp/computation/job_state/job_init_context.h>

#include <yt/yt/core/actions/cancelable_context.h>

#include <algorithm>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

template <class TBase>
TCompanionComputationBaseAdapter<TBase>::TCompanionComputationBaseAdapter(
    TComputationContextPtr context,
    TDynamicComputationContextPtr dynamicContext)
    : TBase(std::move(context), std::move(dynamicContext))
{
    CompanionManager_ = this->GetContext()
        ->GetStaticResource(CompanionManagerAlias)
        ->template As<TCompanionManager>();
    CompanionClient_ = CompanionManager_->CreateCompanionClient(
        this->GetContext()->StatusProfiler,
        this->GetContext()->Profiler);
    // Strictly the last constructor action, before any registration can reach
    // the companion: the reconcile pass removes companion jobs absent from
    // the live set, and a throw after this line must run the destructor.
    CompanionManager_->RegisterLiveJob(this->GetJobId(), CompanionClient_);
}

template <class TBase>
TCompanionComputationBaseAdapter<TBase>::~TCompanionComputationBaseAdapter()
{
    for (const auto& [resource, callback] : ResourceStateChangedSubscriptions_) {
        resource->UnsubscribeCompanionStateChanged(callback);
    }
    // Sends one prompt removal and leaves the rest to the reconcile pass;
    // never blocks, so teardown does not wait on a stuck companion.
    CompanionManager_->UnregisterLiveJob(this->GetJobId(), CompanionClient_);
}

template <class TBase>
void TCompanionComputationBaseAdapter<TBase>::FetchAndValidateCompanionInfo()
{
    CompanionInfo_ = CompanionClient_->GetCompanionInfo();
    auto computationIt = CompanionInfo_->Computations.find(this->GetComputationId());
    if (computationIt == CompanionInfo_->Computations.end()) {
        THROW_ERROR_EXCEPTION("There is no corresponding computation in companion")
            .With("computation_id", this->GetComputationId());
    }
    ValidateCompanionFunctionIds(*GetParameters(), *computationIt->second);
}

template <class TBase>
std::vector<typename TCompanionComputationBaseAdapter<TBase>::TRequiredCompanionResource>
TCompanionComputationBaseAdapter<TBase>::GetRequiredCompanionResources()
{
    std::vector<TRequiredCompanionResource> result;
    for (const auto& [resourceId, description] : this->GetSpec()->RequiredResourceIds) {
        // Only worker-side required resources are present in the computation context.
        if (!description->Worker) {
            continue;
        }
        const auto& alias = description->Alias ? *description->Alias : resourceId;
        auto resource = this->GetContext()->GetStaticResource(alias)->template TryAs<TCompanionResource>();
        if (resource) {
            result.push_back({
                .ResourceId = resourceId,
                .Alias = alias,
                .Resource = std::move(resource),
            });
        }
    }
    std::sort(
        result.begin(),
        result.end(),
        [] (const TRequiredCompanionResource& lhs, const TRequiredCompanionResource& rhs) {
            return lhs.ResourceId < rhs.ResourceId;
        });
    return result;
}

template <class TBase>
std::vector<TCompanionResourceInstanceReference>
TCompanionComputationBaseAdapter<TBase>::EnsureRequiredCompanionResources(
    bool forceInit,
    bool refreshSubscriptions)
{
    auto requiredResources = GetRequiredCompanionResources();
    if (refreshSubscriptions) {
        RefreshRequiredCompanionResourceSubscriptions(requiredResources);
    }
    if (requiredResources.empty()) {
        return {};
    }

    std::vector<TCompanionResourcePtr> roots;
    roots.reserve(requiredResources.size());
    THashMap<TResourceInstanceId, TResourceId> aliases;
    for (const auto& requiredResource : requiredResources) {
        roots.push_back(requiredResource.Resource);
        aliases[requiredResource.Resource->GetContext()->ResourceInstanceId] = requiredResource.Alias;
    }

    auto snapshot = TCompanionResource::CaptureGraph(roots);
    auto getReferences = [&] {
        auto references = snapshot.GetReferences(aliases);
        std::ranges::sort(references, {}, &TCompanionResourceInstanceReference::ResourceId);
        return references;
    };
    if (!forceInit) {
        auto references = getReferences();
        if (references == PublishedCompanionResourceReferences_) {
            return references;
        }
    }
    snapshot.InitForJob(CompanionClient_, CompanionInfo_->ProcessId, this->GetContext()->StatusProfiler);
    return getReferences();
}

template <class TBase>
void TCompanionComputationBaseAdapter<TBase>::PutRequiredCompanionResourcesToCompanion()
{
    EnsureRequiredCompanionResources(/*forceInit*/ true, /*refreshSubscriptions*/ false);
}

template <class TBase>
void TCompanionComputationBaseAdapter<TBase>::PutRequiredCompanionResourcesToCompanionWithReconfigure()
{
    EnsureRequiredCompanionResources(/*forceInit*/ true);
}

template <class TBase>
void TCompanionComputationBaseAdapter<TBase>::RefreshRequiredCompanionResourceSubscriptions(
    const std::vector<TRequiredCompanionResource>& requiredResources)
{
    bool unchanged = requiredResources.size() == ResourceStateChangedSubscriptions_.size();
    if (unchanged) {
        for (int index = 0; index < std::ssize(requiredResources); ++index) {
            if (requiredResources[index].Resource != ResourceStateChangedSubscriptions_[index].first) {
                unchanged = false;
                break;
            }
        }
    }
    if (unchanged) {
        return;
    }

    for (const auto& [resource, callback] : ResourceStateChangedSubscriptions_) {
        resource->UnsubscribeCompanionStateChanged(callback);
    }
    ResourceStateChangedSubscriptions_.clear();

    // Notifications run in their own fibers, outside the job executor's future.
    const auto& context = this->GetContext();
    auto invoker = context->JobCancelableContext
        ? context->JobCancelableContext->CreateInvoker(context->SerializedInvoker)
        : context->SerializedInvoker;

    // Each direct resource propagates changes in its own dependencies once
    // the primary companion has accepted the prepared generation.
    for (const auto& requiredResource : requiredResources) {
        auto callback = BIND(&TCompanionComputationBaseAdapter::OnRequiredCompanionResourceStateChanged, MakeWeak(this))
            .Via(invoker);
        requiredResource.Resource->SubscribeCompanionStateChanged(callback);
        ResourceStateChangedSubscriptions_.emplace_back(requiredResource.Resource, std::move(callback));
    }
}

template <class TBase>
void TCompanionComputationBaseAdapter<TBase>::OnRequiredCompanionResourceStateChanged()
{
    const auto& Logger = this->GetContext()->Logger;
    try {
        PutJobInfoToCompanion();
    } catch (const std::exception& ex) {
        // Healed in-band later: ProcessBatch returns ResourceNotInitialized and
        // the retry loop re-sends init.
        YT_TLOG_WARNING("Failed to propagate prepared companion resource state to companion")
            .With("ComputationId", this->GetComputationId())
            .With(ex);
    }
}

template <class TBase>
void TCompanionComputationBaseAdapter<TBase>::ValidateCompanionStateFormat(const TCompanionStateDescriptor& descriptor)
{
    YT_VERIFY(CompanionInfo_);
    const auto& computationInfo = GetOrCrash(CompanionInfo_->Computations, this->GetComputationId());
    auto formatName = FormatEnum(descriptor.Format);
    const auto& supportedFormats = computationInfo->SupportedStateFormats;
    auto isSupported = std::any_of(
        supportedFormats.begin(),
        supportedFormats.end(),
        [&] (const auto& supportedFormat) {
            return TStringBuf(supportedFormat) == TStringBuf(formatName);
        });
    THROW_ERROR_EXCEPTION_UNLESS(
        isSupported,
        "Companion does not support the wire format of state %Qv; update the companion SDK",
        descriptor.StateName)
        .With("computation_id", this->GetComputationId())
        .With("state_format", formatName)
        .With("supported_state_formats", supportedFormats);
}

template <class TBase>
void TCompanionComputationBaseAdapter<TBase>::PutJobInfoToCompanion()
{
    // Resource delivery can yield to a job reconfiguration on the same invoker.
    auto companionResources = EnsureRequiredCompanionResources(/*forceInit*/ false);
    const auto& jobContext = this->GetContext()->JobCancelableContext;
    if (jobContext && jobContext->IsCanceled()) {
        jobContext->GetCancelationError()
            .ThrowOnError();
    }
    auto putJobRequest = New<TCompanionPutJobRequest>();
    putJobRequest->JobId = this->GetJobId();
    putJobRequest->ComputationId = this->GetComputationId();
    putJobRequest->ComputationSpec = this->GetSpec();
    putJobRequest->DynamicComputationSpec = this->GetDynamicSpec();
    putJobRequest->JobStreamSpecs = this->GetContext()->StreamSpecStorage->GetStreamSpecs();
    putJobRequest->CompanionResources = std::move(companionResources);
    putJobRequest->PartitionId = this->GetPartitionId();

    auto putJobResponse = CompanionClient_->PutJob(
        putJobRequest,
        this->GetContext()->ExternalMetricsReporter);
    if (putJobResponse->Status != ECompanionResponseStatus::Ok) {
        THROW_ERROR_EXCEPTION("Failed to put job to companion")
            .With("job_id", putJobRequest->JobId)
            .With("computation_id", this->GetComputationId());
    }
    PublishedCompanionResourceReferences_ = putJobRequest->CompanionResources;
}

template <class TBase>
void TCompanionComputationBaseAdapter<TBase>::PutJobInfoToCompanionWithReconfigure()
{
    // Initial publish.
    PutJobInfoToCompanion();

    // Re-publish on dynamic spec changes.
    this->SubscribeOnReconfigure(BIND([this] {
        PutJobInfoToCompanion();
    }));
}

template <class TBase>
void TCompanionComputationBaseAdapter<TBase>::InitCompanionJob()
{
    FetchAndValidateCompanionInfo();

    PutJobInfoToCompanionWithReconfigure();
}

template <class TBase>
THashMap<TStateName, ICompanionStateAdapterPtr> TCompanionComputationBaseAdapter<TBase>::CreateJoinedStateAdapters(
    const IJobInitContextPtr& initContext)
{
    THashMap<TStateName, ICompanionStateAdapterPtr> adapters;
    for (const auto& [stateName, _] : this->GetSpec()->ExternalStateJoiners) {
        YT_TLOG_EVENT(this->Logger, NLogging::ELogLevel::Debug, "Initializing JoinedStateAdapter")
            .With("StateName", stateName);

        auto adapter = initContext->CreateJoinedCompanionStateAdapter(stateName);
        ValidateCompanionStateFormat(adapter->Describe());
        adapters.emplace(stateName, std::move(adapter));
    }
    return adapters;
}

template <class TBase>
TCompanionResponsePtr TCompanionComputationBaseAdapter<TBase>::DoProcessWithCompanion(
    const TCompanionProcessRequestPtr& request)
{
    if (CompanionInfo_->SupportsThrottlerCallbacks) {
        request->NoThrottlers = this->GetDynamicContext()->Throttlers.empty();
        if (!request->NoThrottlers) {
            request->OpenThrottlerAttempt = BIND(
                &TCompanionManager::OpenThrottlerAttempt,
                CompanionManager_,
                this->GetJobId(),
                CompanionClient_,
                this->GetThrottlerFactory());
        }
    }
    auto response = ProcessWithCompanionHealing(
        CompanionClient_,
        request,
        this->GetContext()->ExternalMetricsReporter,
        [this] {
            return EnsureRequiredCompanionResources(/*forceInit*/ true);
        });

    if (response->Status != ECompanionResponseStatus::Ok) {
        THROW_ERROR_EXCEPTION("Failed to process with companion")
            .With("job_id", this->GetJobId())
            .With("computation_id", this->GetComputationId())
            .With("status", response->Status);
    }

    PublishedCompanionResourceReferences_ = request->CompanionResources;
    return response;
}

template <class TBase>
template <class TRequestType>
TIntrusivePtr<TRequestType> TCompanionComputationBaseAdapter<TBase>::CreateCompanionRequest()
{
    auto companionResources = EnsureRequiredCompanionResources(/*forceInit*/ false);
    auto request = New<TRequestType>();
    request->JobId = this->GetJobId();
    request->ComputationId = this->GetComputationId();
    request->ComputationSpec = this->GetSpec();
    request->DynamicComputationSpec = this->GetDynamicSpec();
    request->JobStreamSpecs = this->GetContext()->StreamSpecStorage->GetStreamSpecs();
    request->PartitionId = this->GetPartitionId();
    // The same epoch state the in-process host exposes through its runtime context.
    request->WatermarkState = this->GetWatermarkState();
    request->CurrentTimestamp = request->WatermarkState->GetCurrentTimestamp();
    request->EpochUniqueSeqNo = this->GetEpochUniqueSeqNo();
    if (companionResources != PublishedCompanionResourceReferences_) {
        // Rebind the job before user code observes a new generation or incarnation.
        request->SendJobInfo = true;
    }
    request->CompanionResources = std::move(companionResources);
    return request;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
