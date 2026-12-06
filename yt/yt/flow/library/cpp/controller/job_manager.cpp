#include "private.h"
#include "resource_instances.h"

#include "job_balancer.h"
#include "job_balancer_common.h"
#include "job_manager.h"
#include "partition_traverse.h"
#include "state_manager.h"
#include "window_progress_tracker.h"
#include "window_status.h"
#include "yt_connector.h"

#include <yt/yt/flow/library/cpp/common/computation.h>
#include <yt/yt/flow/library/cpp/common/computation_controller.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/init_context.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/resource.h>
#include <yt/yt/flow/library/cpp/common/resource_controller.h>
#include <yt/yt/flow/library/cpp/common/resource_manager.h>
#include <yt/yt/flow/library/cpp/common/sink_controller.h>
#include <yt/yt/flow/library/cpp/common/source_controller.h>
#include <yt/yt/flow/library/cpp/common/state.h>
#include <yt/yt/flow/library/cpp/common/time_provider.h>
#include <yt/yt/flow/library/cpp/common/trigger_condition.h>

#include <yt/yt/flow/library/cpp/misc/status_profiler.h>
#include <yt/yt/flow/library/cpp/partitioning/partitioning_coordinator.h>

#include <yt/yt/flow/library/cpp/client/public.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/fluent.h>

#include <library/cpp/iterator/concatenate.h>

#include <util/generic/set.h>

namespace NYT::NFlow::NController {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ControllerLogger;

////////////////////////////////////////////////////////////////////////////////

//! This is the "infinity" value that we report to the LastPartitionOkTime metrics if the job had never been seen in "OK" state.
static constexpr TDuration LastPartitionOkTimeInf = TDuration::Minutes(30);

////////////////////////////////////////////////////////////////////////////////

namespace {

void CreateSources(
    NPartitioning::TComputationConnectorControllers* connectors,
    const TComputationControllerContextPtr& context,
    const TComputationSpecPtr& spec,
    const TDynamicComputationSpecPtr& dynamicSpec)
{
    for (const auto& [streamId, sourceSpec] : spec->SourceStreams) {
        auto dynamicSourceSpec = GetOrDefault(dynamicSpec->SourceStreams, streamId, New<TDynamicSourceSpec>());
        auto sourceContext = New<TSourceControllerContext>();
        static_cast<TComputationControllerContextBase&>(*sourceContext) = *context;
        sourceContext->SourceStreamId = streamId;
        sourceContext->SourceSpec = sourceSpec;
        sourceContext->Profiler = sourceContext->Profiler.WithPrefix("/source").WithTag("stream_id", streamId.Underlying());
        sourceContext->StatusProfiler = sourceContext->StatusProfiler->WithPrefix(Format("/sources/%v", streamId));
        auto profilers = New<NPartitioning::TSourceGroupProfilers>(sourceContext->StatusProfiler->WithPrefix("/groups"));
        sourceContext->GetGroupProfiler = BIND(&NPartitioning::TSourceGroupProfilers::Get, profilers);
        connectors->SourceGroupProfilers.emplace(streamId, std::move(profilers));
        sourceContext->Logger = sourceContext->Logger.WithTag("SourceStreamId", streamId);
        auto dynamicSourceContext = New<TDynamicSourceControllerContext>();
        dynamicSourceContext->DynamicSourceSpec = dynamicSourceSpec;
        auto controller = TRegistry::Get()->CreateSourceController(sourceContext, dynamicSourceContext);
        EmplaceOrCrash(connectors->Sources, streamId, controller);
        for (const auto& [_, resource] : context->StaticResources) {
            resource->GetCancelableContext()->PropagateTo(controller->GetCancelableContext());
        }
    }
}

void CreateSinks(
    NPartitioning::TComputationConnectorControllers* connectors,
    const TComputationControllerContextPtr& context,
    const TComputationSpecPtr& spec,
    const TDynamicComputationSpecPtr& dynamicSpec)
{
    for (const auto& [sinkId, sinkSpec] : spec->Sinks) {
        auto dynamicSinkSpec = GetOrDefault(dynamicSpec->Sinks, sinkId, New<TDynamicSinkSpec>());
        auto sinkContext = New<TSinkControllerContext>();
        static_cast<TComputationControllerContextBase&>(*sinkContext) = *context;
        sinkContext->SinkId = sinkId;
        sinkContext->SinkSpec = sinkSpec;
        sinkContext->Profiler = sinkContext->Profiler.WithPrefix("/sink").WithTag("sink_id", sinkId.Underlying());
        sinkContext->StatusProfiler = sinkContext->StatusProfiler->WithPrefix(Format("/sinks/%v", sinkId));
        sinkContext->Logger = sinkContext->Logger.WithTag("SinkId", sinkId);
        auto dynamicSinkContext = New<TDynamicSinkControllerContext>();
        dynamicSinkContext->DynamicSinkSpec = dynamicSinkSpec;
        auto controller = TRegistry::Get()->CreateSinkController(sinkContext, dynamicSinkContext);
        EmplaceOrCrash(connectors->Sinks, sinkId, controller);
        for (const auto& [_, resource] : context->StaticResources) {
            resource->GetCancelableContext()->PropagateTo(controller->GetCancelableContext());
        }
    }
}

void InitConnectors(const NPartitioning::TComputationConnectorControllers& connectors, const IInitContextPtr& initContext)
{
    for (const auto& [streamId, source] : connectors.Sources) {
        auto sourceInitContext = initContext->WithPrefix(Format("%v/%v", SourcesStateNameSegment, streamId));
        // Changing the source identity starts a fresh state under the new partition key namespace.
        if (auto identity = source->GetSourceIdentity(); !identity.empty()) {
            sourceInitContext = sourceInitContext->WithPrefix(identity);
        }
        source->Init(std::move(sourceInitContext));
    }
    for (const auto& [sinkId, sink] : connectors.Sinks) {
        sink->Init(initContext->WithPrefix(Format("%v/%v", SinksStateNameSegment, sinkId)));
    }
}

void ReconfigureConnectors(const NPartitioning::TComputationConnectorControllers& connectors, const TDynamicComputationControllerContextPtr& context)
{
    for (const auto& [streamId, source] : connectors.Sources) {
        auto dynamicSourceContext = New<TDynamicSourceControllerContext>();
        dynamicSourceContext->DynamicSourceSpec = GetOrDefault(context->DynamicComputationSpec->SourceStreams, streamId, New<TDynamicSourceSpec>());
        source->Reconfigure(dynamicSourceContext);
    }
    for (const auto& [sinkId, sink] : connectors.Sinks) {
        auto dynamicSinkContext = New<TDynamicSinkControllerContext>();
        dynamicSinkContext->DynamicSinkSpec = GetOrDefault(context->DynamicComputationSpec->Sinks, sinkId, New<TDynamicSinkSpec>());
        sink->Reconfigure(dynamicSinkContext);
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TJobManager
    : public IJobManager
{
public:
    TJobManager(TJobManagerContextPtr context, TPipelineSpecPtr spec, TDynamicPipelineSpecPtr dynamicSpec, TJobManagerStatePtr state, IPipelineAuthenticatorPtr authenticator)
        : Context_(std::move(context))
        , Spec_(std::move(spec))
        , State_(CloneYsonStruct(state))
        , StateManager_(New<TStateManager>(State_))
        , PipelineAuthenticator_(std::move(authenticator))
        , DynamicSpec_(std::move(dynamicSpec))
        , ResourceManager_(CreateResourceManager(CreateResourceManagerContext(), Spec_->Resources, DynamicSpec_->Resources))
        , ComputationControllers_()
        , Profiler_(WithPipelineRelatedTags(
            ControllerProfiler()
                .WithGlobal()
                .WithPrefix("/job_manager")))
        , FailedJobsCounter_(Profiler_.Counter("/failed_jobs"))
        , SucceededJobsCounter_(Profiler_.Counter("/succeeded_jobs"))
        , LostJobsCounter_(Profiler_.Counter("/lost_jobs"))
        , PartitioningMutationsCounter_(Profiler_.Counter("/partitioning_mutations"))
        , DistributingMutationsCounter_(Profiler_.Counter("/distributing_mutations"))
        , MaxTimeSincePartitionOkGauge_(Profiler_.Gauge("/max_time_since_partition_ok"))
        , RawInflightPointsGauge_(Profiler_.Gauge("/raw_inflight_point_count"))
        , AggregateInflightPointsGauge_(Profiler_.Gauge("/aggregate_inflight_point_count"))
        , AggregateProgressTime_(Profiler_.Timer("/aggregate_progress_time"))
        , WindowProgressProcessTime_(Profiler_.Timer("/window_progress_process_time"))
        , WindowProgressCommitTime_(Profiler_.Timer("/window_progress_commit_time"))
    {
        YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->MainCycleInvoker);

        auto stopOnFailure = Finally([&] {
            StopControllers();
        });

        THROW_ERROR_EXCEPTION_UNLESS(State_, "Initial JobManagerState cannot be null");

        THashSet<TWorkerGroupId> workerGroups;

        // Collect the controller-side required resources across all computations and load them
        // once. LoadRequiredResources also drives the always-on resources, so it is called even
        // when the set is empty.
        THashSet<TResourceId> requiredResourceIds;
        for (const auto& [computationId, spec] : Spec_->Computations) {
            for (const auto& [resourceId, resourceDescription] : spec->RequiredResourceIds) {
                if (resourceDescription->Controller) {
                    requiredResourceIds.insert(resourceId);
                }
            }
        }
        WaitFor(ResourceManager_->LoadRequiredResources(requiredResourceIds))
            .ThrowOnError();

        for (const auto& [computationId, spec] : Spec_->Computations) {
            const auto dynamicSpec = GetOrDefault(DynamicSpec_->Computations, computationId, New<TDynamicComputationSpec>());
            workerGroups.insert(spec->WorkerGroup);
            auto context = New<TComputationControllerContext>();
            context->ComputationSpec = spec;
            context->ComputationId = computationId;
            context->TimeProvider = Context_->TimeProvider;
            context->VersionProvider = Context_->VersionProvider;
            context->Profiler = WithPipelineRelatedTags(
                ControllerProfiler()
                    .WithPrefix("/computation")
                    .WithTag("computation_id", computationId.Underlying())
                    .WithGlobal());
            context->StatusProfiler = Context_->StatusProfiler->WithPrefix(Format("/computation_controllers/%v", computationId.Underlying()));
            context->Logger = Logger().WithTag("ComputationId", computationId);
            SourceWatermarkDiagnostics_.emplace(
                computationId,
                TSourceWatermarkDiagnostics{
                    .Sensors = NProfiling::TSensorsOwner(context->Profiler),
                    .Logger = context->Logger,
                    .IdleStall = context->StatusProfiler->ErrorState("/idle_partitions_watermark_stall"),
                });
            context->ClientsCache = Context_->ClientsCache;
            context->PipelinePath = Context_->PipelinePath;
            context->Invoker = Context_->MainCycleInvoker;
            context->PublicLogger = PublicControllerLogger().WithTag("ComputationId", computationId);
            auto dynamicContext = New<TDynamicComputationControllerContext>();
            dynamicContext->DynamicComputationSpec = dynamicSpec;

            for (const auto& [resourceId, resourceDescription] : spec->RequiredResourceIds) {
                if (!resourceDescription->Controller) {
                    continue;
                }

                auto aliasResourceId = resourceDescription->Alias ? *resourceDescription->Alias : resourceId;
                EmplaceOrCrash(context->StaticResources, aliasResourceId, ResourceManager_->Get(resourceId));
            }

            YT_TLOG_INFO("Creating controller")
                .With("ComputationId", computationId);
            try {
                auto& connectors = Connectors_[computationId];
                CreateSources(&connectors, context, spec, dynamicSpec);
                CreateSinks(&connectors, context, spec, dynamicSpec);
                auto controller = TRegistry::Get()->CreateComputationController(context, dynamicContext);
                ComputationControllers_[computationId] = controller;
                for (const auto& [_, resource] : context->StaticResources) {
                    resource->GetCancelableContext()->PropagateTo(controller->GetCancelableContext());
                }
                if (auto error = controller->GetStatus()) {
                    error->ThrowOnError();
                }
                auto initContext = StateManager_->CreateContext(computationId);
                controller->Init(initContext);
                InitConnectors(connectors, initContext);
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Failed to create computation controller")
                    .With("computation_id", computationId)
                    .With(ex);
            }
        }

        PartitioningCoordinator_ = New<NPartitioning::TPartitioningCoordinator>(
            ComputationControllers_,
            Connectors_,
            Spec_,
            StateManager_->CreatePartitioningContext(),
            StateManager_->GetUnclaimedLegacyPartitioningStates(),
            Context_->VersionProvider,
            Logger(),
            PublicControllerLogger(),
            Profiler_.WithPrefix("/partitioning"),
            Context_->StatusProfiler->WithPrefix("/partitioning"));

        for (const auto& [resourceId, resourceSpec] : Spec_->Resources) {
            auto resourceControllerContext = New<TResourceControllerContext>();
            resourceControllerContext->ResourceId = resourceId;
            resourceControllerContext->ResourceSpec = resourceSpec;
            resourceControllerContext->PipelineAuthenticator = PipelineAuthenticator_;
            resourceControllerContext->ClientsCache = Context_->ClientsCache;
            resourceControllerContext->HttpClient = Context_->HttpClient;
            resourceControllerContext->PipelinePath = Context_->PipelinePath;
            resourceControllerContext->Invoker = Context_->MainCycleInvoker;
            resourceControllerContext->TimeProvider = Context_->TimeProvider;
            resourceControllerContext->VersionProvider = Context_->VersionProvider;
            resourceControllerContext->Logger = Logger().WithTag("ResourceController", resourceId);
            resourceControllerContext->Profiler = WithPipelineRelatedTags(
                ControllerProfiler()
                    .WithPrefix("/resource_controller")
                    .WithTag("resource", resourceId.Underlying())
                    .WithGlobal());
            resourceControllerContext->StatusProfiler = Context_->StatusProfiler->WithPrefix(Format("/resource_controllers/%v", resourceId.Underlying()));

            auto dynamicResourceControllerContext = New<TDynamicResourceControllerContext>();
            dynamicResourceControllerContext->DynamicResourceSpec = GetOrDefault(DynamicSpec_->Resources, resourceId, New<TDynamicResourceSpec>());

            YT_TLOG_INFO("Creating resource controller")
                .With("ResourceId", resourceId);
            try {
                auto resourceController = TRegistry::Get()->CreateResourceController(
                    resourceControllerContext,
                    dynamicResourceControllerContext);
                YT_VERIFY(resourceController);
                EmplaceOrCrash(ResourceControllers_, resourceId, TResourceControllerEntry{
                        .Controller = resourceController,
                        .TargetRevisionError = resourceControllerContext->StatusProfiler->ErrorState("/target_revision"),
                                                                 });
                resourceController->Init(StateManager_->CreateResourceContext(resourceId));
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Failed to create resource controller")
                    .With("resource_id", resourceId)
                    .With(ex);
            }
        }

        for (const auto& [resourceId, spec] : Spec_->Resources) {
            const auto& controller = GetOrCrash(ResourceControllers_, resourceId).Controller;
            for (const auto& [dependencyId, _] : spec->Dependencies) {
                auto it = ResourceControllers_.find(dependencyId);
                THROW_ERROR_EXCEPTION_UNLESS(it != ResourceControllers_.end(), "Unknown resource dependency %Qv of resource %Qv", dependencyId, resourceId);
                it->second.Controller->GetCancelableContext()->PropagateTo(controller->GetCancelableContext());
            }
        }

        for (const auto& workerGroup : workerGroups) {
            EmplaceOrCrash(BalanceSynchronizers_, workerGroup, NBalancer::CreateBalanceAsyncSynchronizer(Profiler_.WithPrefix("/job_balancer"), workerGroup));
            auto errorStatePath = workerGroup.Underlying().empty()
                ? "/insufficient_workers/default"
                : Format("/insufficient_workers/groups/%v", workerGroup.Underlying());
            EmplaceOrCrash(
                InsufficientWorkersErrorStates_,
                workerGroup,
                Context_->StatusProfiler->ErrorState(errorStatePath));
        }
        ActualizeBalancing();
        stopOnFailure.Release();
    }

    ~TJobManager() override
    {
        StopControllers();
    }

    std::optional<TError> GetStatus() const override
    {
        for (const auto& [resourceId, entry] : ResourceControllers_) {
            if (auto error = entry.Controller->GetStatus()) {
                return TError("Resource controller %Qv stopped",
                    resourceId)
                    .With(*error);
            }
        }
        for (const auto& [computationId, controller] : ComputationControllers_) {
            if (auto error = controller->GetStatus()) {
                return TError("Computation controller %Qv stopped",
                    computationId)
                    .With(*error);
            }
        }
        for (const auto& [computationId, connectors] : Connectors_) {
            for (const auto& [sourceStreamId, source] : connectors.Sources) {
                if (auto error = source->GetStatus()) {
                    return TError("Source controller %Qv of computation %Qv stopped", sourceStreamId, computationId).With(*error);
                }
            }
            for (const auto& [sinkId, sink] : connectors.Sinks) {
                if (auto error = sink->GetStatus()) {
                    return TError("Sink controller %Qv of computation %Qv stopped", sinkId, computationId).With(*error);
                }
            }
        }
        for (const auto& [resourceId, status] : ResourceManager_->CollectResourceStatuses()) {
            if (!status->LoadError.IsOK()) {
                return TError("Controller resource %Qv stopped",
                    resourceId)
                    .With(status->LoadError);
            }
        }
        return std::nullopt;
    }

    void ActualizeBalancing()
    {
        const auto dynamicJobManagerSpec = DynamicSpec_->JobManager;
        for (const auto& [workerGroup, balanceSynchronizer] : BalanceSynchronizers_) {
            const auto groupJobBalancerSpec = GetOrDefault(dynamicJobManagerSpec->WorkerGroupOverride, workerGroup, dynamicJobManagerSpec);
            if (groupJobBalancerSpec->AsyncBalancing) {
                balanceSynchronizer->StartBalancing(Context_->Invoker);
            } else {
                balanceSynchronizer->StopBalancing();
            }
        }
    }

    void BeginIteration(const TFlowViewPtr& committedFlowView) override
    {
        BalanceSnapshotPending_ = false;
        PartitioningCoordinator_->BeginIteration(committedFlowView);
    }

    void Reconfigure(TDynamicPipelineSpecPtr dynamicSpec) override
    {
        auto previousDynamicSpec = DynamicSpec_;
        DynamicSpec_ = std::move(dynamicSpec);

        ActualizeBalancing();

        for (const auto& [computationId, controller] : ComputationControllers_) {
            auto dynamicContext = New<TDynamicComputationControllerContext>();
            auto iter = DynamicSpec_->Computations.find(computationId);
            if (iter != DynamicSpec_->Computations.end()) {
                dynamicContext->DynamicComputationSpec = iter->second;
            } else {
                dynamicContext->DynamicComputationSpec = New<TDynamicComputationSpec>();
            }
            controller->Reconfigure(dynamicContext);
            ReconfigureConnectors(GetOrCrash(Connectors_, computationId), dynamicContext);
        }

        for (auto& [resourceId, entry] : ResourceControllers_) {
            auto previousDynamicResourceSpec = GetOrDefault(
                previousDynamicSpec->Resources,
                resourceId,
                New<TDynamicResourceSpec>());
            auto dynamicResourceSpec = GetOrDefault(
                DynamicSpec_->Resources,
                resourceId,
                New<TDynamicResourceSpec>());
            if (NYTree::AreNodesEqual(
                NYTree::ConvertToNode(previousDynamicResourceSpec),
                NYTree::ConvertToNode(dynamicResourceSpec)))
            {
                continue;
            }

            auto dynamicContext = New<TDynamicResourceControllerContext>();
            dynamicContext->DynamicResourceSpec = std::move(dynamicResourceSpec);
            entry.Controller->Reconfigure(dynamicContext);
        }
    }

    void UpdatePartitionStatuses(const TFlowViewPtr& flowView) override
    {
        const auto& execution = flowView->State->ExecutionSpec;
        const auto epoch = execution->GetEpoch();
        const auto minUpdateTime = TInstant::Now() - execution->DynamicPipelineSpec->GetValue()->JobManager->LostJobTimeout;
        THashMap<TComputationId, IComputationController::TPartitionStatuses> computationStatuses;
        THashMap<TComputationId, THashMap<TSinkId, TSinkPartitionStatuses>> sinkStatuses;
        for (const auto& [partitionId, partition] : execution->Layout->Partitions) {
            if (!partition->CurrentJobId) {
                continue;
            }
            const auto& report = flowView->Feedback->GetFreshCurrentJobStatus(partitionId, minUpdateTime);
            if (!report || !report->PartitionStatus || report->IsFinished || !report->Error.IsOK() ||
                report->JobId != *partition->CurrentJobId || !execution->Layout->Jobs.contains(report->JobId))
            {
                continue;
            }
            if (report->Epoch == epoch) {
                computationStatuses[partition->ComputationId].emplace_back(partition, report->PartitionStatus);
            }
            if (partition->SourceKey) {
                for (const auto& [sinkId, payload] : report->PartitionStatus->SinkStatuses) {
                    sinkStatuses[partition->ComputationId][sinkId].emplace(*partition->SourceKey, TSinkPartitionStatus{.Status = payload});
                }
            }
        }
        for (const auto& [computationId, controller] : ComputationControllers_) {
            controller->UpdatePartitionStatuses(GetOrDefaultReference(computationStatuses, computationId));
            for (const auto& [sinkId, sink] : GetOrCrash(Connectors_, computationId).Sinks) {
                sink->UpdatePartitionStatuses(GetOrDefaultReference(sinkStatuses[computationId], sinkId));
            }
        }
    }

    void AggregateTraverseData(
        const TFlowViewPtr& flowView,
        const TJobInflightPoints& incoming,
        const THashMap<TJobId, TJobStatusPtr>& jobReports,
        const TFlowState* committedState) override
    {
        auto timer = NProfiling::TEventTimerGuard(AggregateProgressTime_);
        ReadAlignmentEventWatermarks_.clear();
        if (Spec_->ExperimentalProgressMode == EProgressMode::Traverse) {
            flowView->State->Progress.Reset();
            AggregatePartitionTraverses(flowView);
            return;
        }

        const auto previousInputWatermark = flowView->State->Progress
            ? flowView->State->Progress->InputSystemWatermark
            : flowView->State->TraverseData->InputSystemWatermark;
        const auto& execution = flowView->State->ExecutionSpec;
        const bool replay = PendingProgressFacts_ && PendingProgressFacts_->Epoch == execution->GetEpoch();
        auto observations = CollectWindowObservations(flowView, PartitioningCoordinator_.Get(), jobReports);
        if (replay) {
            // Older facts keep their timestamp on retry. Only matching live owners and
            // source coverage can authorize drain, suppression and GC in this iteration.
            for (const auto& [computationId, fresh] : observations.Computations) {
                const auto* sampled = PendingProgressFacts_->Computations.FindPtr(computationId);
                if (!sampled || !HasSameProgressCoverage(*sampled, fresh)) {
                    flowView->EphemeralState->TraverseUncoveredComputations.insert(computationId);
                    observations.PartitionReports.erase(computationId);
                    observations.LocalStates.erase(computationId);
                }
            }
        }
        if (!WindowProgressTracker_) {
            WindowProgressTracker_ = std::make_unique<TWindowProgressTracker>(*Spec_, *execution->ExtendedPipelineSpec->GetValue());
        }
        // On a persistence retry, keep the observation's original cluster time. Fresh
        // statuses still constrain drain and GC in #FinalizeWindowStatus().
        if (!PendingProgressFacts_ || PendingProgressFacts_->Epoch != execution->GetEpoch()) {
            const auto clock = WaitFor(Context_->TimeProvider->GenerateGlobalUniqueSeqNo())
                .ValueOrThrow();
            PendingProgressFacts_.emplace(TProgressFacts{
                .Epoch = execution->GetEpoch(),
                .ObservedAt = NTransactionClient::TTimestamp(clock.UniqueSeqNo.Underlying()),
                .Computations = std::move(observations.Computations),
            });
        }
        NProfiling::TWallTimer processTimer;
        auto result = WindowProgressTracker_->Process(
            *flowView->State,
            incoming,
            PendingProgressFacts_->Computations,
            PendingProgressFacts_->ObservedAt);
        WindowProgressProcessTime_.Record(processTimer.GetElapsedTime());

        auto& previous = flowView->State->Progress;
        if (!previous && committedState) {
            RestoreConsumerWatermarks(*committedState, &result);
        }
        auto progress = New<TPipelineStatus>();
        progress->Epoch = execution->GetEpoch();
        for (const auto& [computationId, streams] : result.Streams) {
            const auto& spec = GetOrCrash(Spec_->Computations, computationId);
            for (const auto& [localId, status] : streams) {
                const bool input = spec->InputStreamIds.contains(localId);
                const auto key = input ? localId : MakeGlobalStreamId(computationId, localId, spec);
                if (previous) {
                    const auto* oldStatuses = input ? previous->ConsumerInputs.FindPtr(computationId) : &previous->Streams;
                    if (const auto* old = oldStatuses ? oldStatuses->FindPtr(key) : nullptr) {
                        status->InflightMetrics = (*old)->InflightMetrics;
                        status->MinTriggerTimestamp = (*old)->MinTriggerTimestamp;
                    }
                }
                auto& statuses = input ? progress->ConsumerInputs[computationId] : progress->Streams;
                statuses.emplace(key, status);
            }
        }
        previous = std::move(progress);
        FinalizeWindowStatus(flowView, observations, previousInputWatermark);

        for (const auto& [computationId, reports] : observations.PartitionReports) {
            const auto& spec = GetOrCrash(Spec_->Computations, computationId);
            if (const auto* policy = result.SourcePolicies.FindPtr(computationId)) {
                GetOrCrash(SourceWatermarkDiagnostics_, computationId).Publish(*policy, spec);
                PartitioningCoordinator_->UpdateSuppressedGroups(computationId, policy->SuppressedGroups);
            }
            if (const auto watermark = GetWindowReadAlignmentWatermark(flowView, spec, reports)) {
                ReadAlignmentEventWatermarks_.emplace(computationId, *watermark);
            }
        }
        UpdateUnitedStreamEpoch(flowView->State->Progress->UnitedStream->Progress->Epoch);
    }

    void RestoreConsumerWatermarks(const TFlowState& committedState, TWindowProgressResult* result) const
    {
        const auto& oldSpec = committedState.ExecutionSpec->PipelineSpec->GetValue();
        if (!oldSpec) {
            return;
        }

        THashSet<TStreamId> unchangedOutputs;
        for (const auto& [computationId, spec] : Spec_->Computations) {
            if (const auto* old = oldSpec->Computations.FindPtr(computationId)) {
                for (const auto& stream : spec->OutputStreamIds) {
                    if ((*old)->OutputStreamIds.contains(stream)) {
                        unchangedOutputs.insert(stream);
                    }
                }
            }
        }

        for (const auto& [computationId, spec] : Spec_->Computations) {
            const auto* old = oldSpec->Computations.FindPtr(computationId);
            const auto* node = committedState.TraverseData->Computations.FindPtr(computationId);
            if (!old || !node) {
                continue;
            }
            for (const auto& stream : spec->InputStreamIds) {
                if (!unchangedOutputs.contains(stream) || !(*old)->InputStreamIds.contains(stream)) {
                    continue;
                }
                if (const auto* saved = (*node)->Streams.FindPtr(stream)) {
                    const auto& progress = GetOrCrash(GetOrCrash(result->Streams, computationId), stream)->Progress;
                    progress->SystemWatermark = std::max(progress->SystemWatermark, (*saved)->SystemWatermark);
                    progress->EventWatermark = std::max(progress->EventWatermark, (*saved)->EventWatermark);
                }
            }
        }
    }

    void AggregatePartitionTraverses(const TFlowViewPtr& flowView)
    {
        const auto& traverseData = flowView->State->TraverseData;
        const auto& spec = flowView->State->ExecutionSpec->PipelineSpec->GetValue();
        const auto& extendedSpec = flowView->State->ExecutionSpec->ExtendedPipelineSpec->GetValue();
        const auto& currentPartitionJobStatuses = flowView->Feedback->PartitionJobStatuses;
        const auto& layout = flowView->State->ExecutionSpec->Layout;

        THashMap<TComputationId, std::vector<TPartitionId>> groupedPartitions;
        for (const auto& [partitionId, partition] : layout->Partitions) {
            // Ignore partitions from unknown computations.
            if (!ComputationControllers_.contains(partition->ComputationId)) {
                continue;
            }
            if (partition->State == EPartitionState::Completed) {
                groupedPartitions[partition->ComputationId].push_back(partitionId);
            } else if (partition->State == EPartitionState::Executing || partition->State == EPartitionState::Completing || partition->State == EPartitionState::Interrupting) {
                auto partitionJobStatusIt = currentPartitionJobStatuses.find(partitionId);
                if (partitionJobStatusIt == currentPartitionJobStatuses.end() || !partitionJobStatusIt->second->LastTraverseData) {
                    YT_TLOG_WARNING("Not all partitions has traverse data")
                        .With("PartitionId", partitionId)
                        .With("ComputationId", partition->ComputationId);
                    return;
                }
                groupedPartitions[partition->ComputationId].push_back(partitionId);
            }
        }
        THashMap<TComputationId, TErrorOr<NPartitioning::TSourceProgress>> sourceProgress;
        {
            THashSet<TComputationId> uncoveredComputations;
            for (const auto& [computationId, _] : ComputationControllers_) {
                const auto& partitions = groupedPartitions[computationId];
                auto snapshot = PartitioningCoordinator_->ObserveProgress(computationId, partitions, flowView);
                if (!PartitioningCoordinator_->IsFullCoverage(snapshot.Topology, partitions, flowView)) {
                    YT_TLOG_INFO("Computation does not have full coverage")
                        .With("ComputationId", computationId);
                    uncoveredComputations.insert(computationId);
                } else {
                    sourceProgress.emplace(computationId, std::move(snapshot.SourceProgress));
                    YT_TLOG_INFO("Computation has full coverage")
                        .With("ComputationId", computationId);
                }
            }
            flowView->EphemeralState->TraverseUncoveredComputations = std::move(uncoveredComputations);
        }
        if (!flowView->EphemeralState->TraverseUncoveredComputations.empty()) {
            YT_TLOG_INFO("Not all computations have full coverage, interrupted traverse data aggregation");
            return;
        }

        YT_TLOG_INFO("Aggregating traverse data");

        THashMap<TComputationId, THashMap<TPartitionId, TNodeTraverseDataPtr>> groupedTraverses;
        for (const auto& [computationId, controller] : ComputationControllers_) {
            groupedTraverses[computationId] = {}; // Sometimes some source computations may not have partitions.
        }
        for (const auto& [computationId, partitions] : groupedPartitions) {
            for (const auto& partitionId : partitions) {
                try {
                    auto partition = GetOrCrash(layout->Partitions, partitionId);
                    auto partitionCodicilGuard = TErrorCodicils::MakeGuard("partition", [&] () -> std::string {
                        return ConvertToYsonString(partition, NYson::EYsonFormat::Text).ToString();
                    });
                    if (partition->State == EPartitionState::Completed) {
                        auto nodeTraverse = MakeCompletedPartitionTraverseData(
                            flowView->State->Epoch,
                            flowView->State->CurrentTimestamp,
                            GetOrCrash(extendedSpec->Computations, computationId));
                        ValidateFromPartitionTraverseData(
                            nodeTraverse,
                            GetOrCrash(spec->Computations, computationId),
                            GetOrCrash(extendedSpec->Computations, computationId));
                        groupedTraverses[computationId][partitionId] = nodeTraverse->Node;
                    } else if (partition->State == EPartitionState::Executing || partition->State == EPartitionState::Completing || partition->State == EPartitionState::Interrupting) {
                        auto& partitionJobStatus = GetOrCrash(currentPartitionJobStatuses, partitionId);
                        ValidateFromPartitionTraverseData(
                            partitionJobStatus->LastTraverseData,
                            GetOrCrash(spec->Computations, computationId),
                            GetOrCrash(extendedSpec->Computations, computationId));
                        groupedTraverses[computationId][partitionId] = partitionJobStatus->LastTraverseData->Node;
                    }
                } catch (const std::exception& ex) {
                    THROW_ERROR_EXCEPTION(ex)
                        .With("computation_id", computationId)
                        .With("partition_id", partitionId);
                }
            }
        }

        std::vector<TStreamTraverseDataPtr> inputStreams;
        std::vector<TStreamTraverseDataPtr> sourceStreams;
        std::vector<TStreamTraverseDataPtr> timerStreams;
        std::vector<TStreamTraverseDataPtr> keyVisitorStreams;
        std::vector<TStreamTraverseDataPtr> outputStreams;
        THashMap<TStreamId, TStreamTraverseDataPtr> streamsTraverseData;
        THashMap<TComputationId, TSystemTimestamp> readAlignmentEventWatermarks;
        for (const auto& [computationId, nodes] : groupedTraverses) {
            auto computationSpec = GetOrCrash(spec->Computations, computationId);
            auto& current = traverseData->Computations[computationId];
            try {
                auto result = AggregatePartitionTraverse(
                    computationId,
                    nodes,
                    current,
                    flowView,
                    GetOrCrash(sourceProgress, computationId).ValueOrThrow());
                if (!computationSpec->SourceStreams.empty() && computationSpec->WatermarkStrategy->WatermarkGenerator) {
                    GetOrCrash(SourceWatermarkDiagnostics_, computationId).Publish(result.SourcePolicy, computationSpec);
                }
                PartitioningCoordinator_->UpdateSuppressedGroups(computationId, result.SourcePolicy.SuppressedGroups);
                flowView->EphemeralState->StreamTraverseDataMetrics[computationId] = std::move(result.StreamMetrics);
                current = std::move(result.AcceptedTraverseData);
                if (result.ReadAlignmentEventWatermark) {
                    readAlignmentEventWatermarks[computationId] = *result.ReadAlignmentEventWatermark;
                }
            } catch (const std::exception& ex) {
                // One failing computation must not abort the whole aggregation - that freezes the
                // traverse (stream metrics, watermarks) of the entire pipeline. Reuse the previous
                // node data: only this computation's streams stay behind.
                if (!current) {
                    THROW_ERROR_EXCEPTION(ex)
                        .With("computation_id", computationId);
                }
                YT_TLOG_EVENT(PublicControllerLogger, NLogging::ELogLevel::Warning, "Failed to process partition traverse data, reusing the previous one")
                    .With("ComputationId", computationId)
                    .With("Error", TError(ex));
            }
            try {
                for (const auto& streamId : computationSpec->InputStreamIds) {
                    auto stream = GetOrCrash(current->Streams, streamId);
                    inputStreams.push_back(stream);
                }
                for (const auto& streamId : GetKeys(computationSpec->SourceStreams)) {
                    auto stream = GetOrCrash(current->Streams, streamId);
                    sourceStreams.push_back(stream);
                    auto globalStreamId = MakeGlobalStreamId(computationId, streamId, computationSpec);
                    EmplaceOrCrash(streamsTraverseData, globalStreamId, stream);
                }
                for (const auto& streamId : GetKeys(computationSpec->TimerStreams)) {
                    auto stream = GetOrCrash(current->Streams, streamId);
                    timerStreams.push_back(stream);
                    auto globalStreamId = MakeGlobalStreamId(computationId, streamId, computationSpec);
                    EmplaceOrCrash(streamsTraverseData, globalStreamId, stream);
                }
                for (const auto& streamId : GetKeys(computationSpec->KeyVisitorStreams)) {
                    auto stream = GetOrCrash(current->Streams, streamId);
                    keyVisitorStreams.push_back(stream);
                    auto globalStreamId = MakeGlobalStreamId(computationId, streamId, computationSpec);
                    EmplaceOrCrash(streamsTraverseData, globalStreamId, stream);
                }
                for (const auto& streamId : computationSpec->OutputStreamIds) {
                    auto stream = GetOrCrash(current->Streams, streamId);
                    outputStreams.push_back(stream);
                    EmplaceOrCrash(streamsTraverseData, streamId, stream);
                }
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION(ex)
                    .With("computation_id", computationId);
            }
        }

        for (const auto& [computationId, computationSpec] : spec->Computations) {
            auto computationTraverseIt = traverseData->Computations.find(computationId);
            if (computationTraverseIt == traverseData->Computations.end()) {
                continue;
            }
            const auto& computationTraverse = computationTraverseIt->second;
            for (const auto& streamId : computationSpec->InputStreamIds) {
                computationTraverse->Streams[streamId] = BuildConsumerStreamTraverseData(
                    GetOrCrash(computationTraverse->Streams, streamId),
                    GetOrCrash(streamsTraverseData, streamId));
            }
        }
        traverseData->Streams = std::move(streamsTraverseData);
        ReadAlignmentEventWatermarks_ = std::move(readAlignmentEventWatermarks);

        YT_TLOG_INFO("TraverseData")
            .With("TraverseData", NYson::ConvertToYsonString(traverseData, NYson::EYsonFormat::Text));
        auto currentTimestamp = flowView->State->CurrentTimestamp;
        std::vector<TStreamTraverseDataPtr> completedStream = {
            MakeCompletedStreamTraverseData(
                flowView->State->ExecutionSpec->GetEpoch(),
                /*systemWatermark*/ currentTimestamp,
                /*eventWatermark*/ currentTimestamp),
        };

        traverseData->UnitedSourceStream = MergeStreamTraverseData(ConcatVectors(sourceStreams, completedStream), EInflightMerge::Sum, /*allowPartial*/ true);
        traverseData->UnitedTimerStream = MergeStreamTraverseData(ConcatVectors(timerStreams, completedStream), EInflightMerge::Sum, /*allowPartial*/ true);
        traverseData->UnitedKeyVisitorStream = MergeStreamTraverseData(ConcatVectors(keyVisitorStreams, completedStream), EInflightMerge::Sum, /*allowPartial*/ true);
        traverseData->UnitedOutputStream = MergeStreamTraverseData(ConcatVectors(outputStreams, completedStream), EInflightMerge::Sum, /*allowPartial*/ true);
        auto unitedInputStream = MergeStreamTraverseData(ConcatVectors(inputStreams, completedStream), EInflightMerge::None);

        // A partition id keeps its range, and its reported watermark is a durable monotone frontier.
        // With full current-layout coverage above, an older-epoch report can only lower this minimum.
        auto newWatermark = std::min(traverseData->UnitedOutputStream->SystemWatermark, unitedInputStream->SystemWatermark);
        if (traverseData->InputSystemWatermark > newWatermark) {
            YT_TLOG_WARNING("Possible data loss: system has events below InputSystemWatermark.")
                .With("InputSystemWatermark", traverseData->InputSystemWatermark)
                .With("ComputedWatermark", newWatermark);
        }
        traverseData->InputSystemWatermark = std::max(newWatermark, traverseData->InputSystemWatermark);

        traverseData->UnitedStream = MergeStreamTraverseData(
            ConcatVectors(sourceStreams, timerStreams, keyVisitorStreams, outputStreams, completedStream),
            EInflightMerge::Sum,
            /*allowPartial*/ true);

        UpdateUnitedStreamEpoch(traverseData->UnitedStream->Epoch);
    }

    void UpdateUnitedStreamEpoch(i64 epoch)
    {
        if (!UnitedStreamLastEpoch_ || UnitedStreamLastEpoch_->first != epoch) {
            UnitedStreamLastEpoch_ = {epoch, TInstant::Now()};
        }
    }

    void UpdateInputStreamsTraverse(const TFlowViewPtr& flowView) override
    {
        const auto& execution = flowView->State->ExecutionSpec;
        if (Spec_->ExperimentalProgressMode == EProgressMode::InflightWindows) {
            THashMap<TStreamId, TStreamProgressPtr> inputs;
            for (const auto& [streamId, stream] : flowView->State->Progress->Streams) {
                inputs.emplace(streamId, stream->Progress);
            }
            execution->InputStreamsProgress->TrySetValue(std::move(inputs), Context_->VersionProvider);
            return;
        }
        execution->InputStreamsTraverse->TrySetValue(flowView->State->TraverseData->Streams, Context_->VersionProvider);
    }

    void UpdateWatermarkState(const TFlowViewPtr& flowView) override
    {
        const auto& traverseData = flowView->State->TraverseData;
        auto watermarkState = New<TWatermarkState>();
        watermarkState->CurrentTimestamp = flowView->State->CurrentTimestamp;
        auto addWatermarks = [&] (const TStreamId& streamId, const auto& progress) {
            auto watermarks = New<TWatermarks>();
            watermarks->SystemWatermark = progress->SystemWatermark;
            watermarks->EventWatermark = progress->EventWatermark;
            watermarkState->Streams.emplace(streamId, std::move(watermarks));
        };
        if (Spec_->ExperimentalProgressMode == EProgressMode::InflightWindows) {
            for (const auto& [streamId, status] : flowView->State->Progress->Streams) {
                addWatermarks(streamId, status->Progress);
            }
        } else {
            for (const auto& [streamId, stream] : traverseData->Streams) {
                addWatermarks(streamId, stream);
            }
        }
        for (const auto& [computationId, computationSpec] : flowView->State->ExecutionSpec->PipelineSpec->GetValue()->Computations) {
            if (computationSpec->WatermarkStrategy->WatermarkAlignment) {
                const auto* readAlignmentEventWatermark = ReadAlignmentEventWatermarks_.FindPtr(computationId);
                const auto& group = computationSpec->WatermarkStrategy->WatermarkAlignment->GroupName;
                if (!watermarkState->AlignmentGroups.contains(group)) {
                    auto watermarks = New<TWatermarks>();
                    watermarks->SystemWatermark = InfinitySystemTimestamp;
                    watermarks->EventWatermark = InfinitySystemTimestamp;
                    watermarkState->AlignmentGroups[group] = watermarks;
                }

                auto& watermarks = watermarkState->AlignmentGroups[group];
                for (const auto& streamId : computationSpec->OutputStreamIds) {
                    watermarks->SystemWatermark = std::min(
                        watermarks->SystemWatermark,
                        watermarkState->GetSystemWatermark(streamId));
                    if (!readAlignmentEventWatermark) {
                        watermarks->EventWatermark = std::min(
                            watermarks->EventWatermark,
                            watermarkState->GetEventWatermark(streamId));
                    }
                }
                if (readAlignmentEventWatermark) {
                    watermarks->EventWatermark = std::min(watermarks->EventWatermark, *readAlignmentEventWatermark);
                }
            }
        }
        flowView->State->ExecutionSpec->WatermarkState->TrySetValue(watermarkState, Context_->VersionProvider);
        UpdateWatermarkHistory(flowView, watermarkState);
    }

    //! Records the published watermarks of the streams that event-time and system-time timers wait for.
    void UpdateWatermarkHistory(const TFlowViewPtr& flowView, const TWatermarkStatePtr& watermarkState)
    {
        THashSet<TStreamId> eventTimeStreams;
        THashSet<TStreamId> systemTimeStreams;
        for (const auto& [_, computationSpec] : Spec_->Computations) {
            for (const auto& [timerId, condition] : BuildTimerTriggerConditions(computationSpec->TimerStreams, computationSpec->StreamsDependency)) {
                if (condition.TimeType == ETimeType::CurrentTime) {
                    continue;
                }

                auto& streams = condition.TimeType == ETimeType::EventTime ? eventTimeStreams : systemTimeStreams;
                for (const auto& [streamId, delay] : condition.StreamsWithDelays) {
                    streams.insert(streamId);
                }
            }
        }

        const auto& watermarkHistory = flowView->State->WatermarkHistory;
        // A changed factor needs no migration: existing elements are never split, so after an increase
        // the bound tightens gradually as new samples arrive.
        auto thinningFactor = DynamicSpec_->JobManager->WatermarkHistoryThinningFactor;
        for (auto timeType : {ETimeType::EventTime, ETimeType::SystemTime}) {
            auto& histories = watermarkHistory->Get(timeType);
            const auto& streams = timeType == ETimeType::EventTime ? eventTimeStreams : systemTimeStreams;
            DropMissingKeys(histories, streams);

            for (const auto& streamId : streams) {
                // The same lookup as the worker's trigger pass, so a missing stream is recorded as zero.
                histories[streamId].Append(flowView->State->CurrentTimestamp, watermarkState->GetWatermark(streamId, timeType), thinningFactor);
            }
        }
    }

    void UpdateResourceControllers(const TFlowViewPtr& flowView) override
    {
        const auto& executionSpec = flowView->State->ExecutionSpec;
        const auto& publishedTargets = executionSpec->ResourceTargetRevisions->GetValue();
        auto targetRevisions = publishedTargets;
        DropMissingKeys(targetRevisions, ResourceControllers_);
        auto pipelineState = executionSpec->PipelineState->GetValue();
        bool inactive = pipelineState == EPipelineState::Stopped ||
            pipelineState == EPipelineState::Paused ||
            pipelineState == EPipelineState::Completed;
        if (inactive) {
            targetRevisions.clear();
        }

        const auto& workerStatuses = flowView->Feedback->WorkerStatuses;
        THashMap<std::string, TWorkerStatusPtr> currentWorkerStatuses;
        for (const auto& [workerAddress, workerStatus] : workerStatuses) {
            const auto worker = GetOrDefault(flowView->State->Workers, workerAddress, nullptr);
            if (workerStatus &&
                workerStatus->WorkerIncarnationId &&
                worker &&
                *workerStatus->WorkerIncarnationId == worker->IncarnationId)
            {
                currentWorkerStatuses.emplace(workerAddress, workerStatus);
            }
        }
        auto controllerStatuses = ResourceManager_->CollectResourceStatuses();
        for (const auto& [resourceId, entry] : ResourceControllers_) {
            auto publishedTarget = GetOrDefault(publishedTargets, resourceId);
            entry.Controller->CollectStatuses(
                currentWorkerStatuses,
                GetOrDefault(controllerStatuses, resourceId),
                publishedTarget ? std::optional(publishedTarget->RevisionId) : std::nullopt);
        }

        for (auto& [resourceId, entry] : ResourceControllers_) {
            if (inactive) {
                entry.TargetRevisionError->ClearError();
                continue;
            }
            TResourceRevisionPtr revision;
            try {
                revision = entry.Controller->BuildTargetRevision();
            } catch (const std::exception& ex) {
                entry.TargetRevisionError->SetError(TError("Failed to build resource %Qv target revision", resourceId)
                        .With(TError(ex)));
                continue;
            }
            entry.TargetRevisionError->ClearError();
            if (!revision) {
                targetRevisions.erase(resourceId);
                continue;
            }

            auto publishedTarget = GetOrDefault(publishedTargets, resourceId);
            if (!publishedTarget || publishedTarget->RevisionId != revision->RevisionId) {
                YT_TLOG_INFO("Publishing resource target revision")
                    .With("ResourceId", resourceId)
                    .With("RevisionId", revision->RevisionId);
            }
            targetRevisions[resourceId] = revision;
        }

        ResourceManager_->Reconfigure(DynamicSpec_->Resources, targetRevisions);
        executionSpec->ResourceTargetRevisions->TrySetValue(std::move(targetRevisions), Context_->VersionProvider);

        THashMap<TResourceId, NYTree::IMapNodePtr> views;
        for (const auto& [resourceId, entry] : ResourceControllers_) {
            auto view = entry.Controller->GetView();
            if (view) {
                views.emplace(resourceId, std::move(view));
            }
        }
        flowView->EphemeralState->ResourceControllerViews = std::move(views);
    }

    void CheckCompletedPartitions(const TFlowViewPtr& flowView) override
    {
        EnsureResourceInstances(flowView);
        std::optional<THashSet<std::string>> waitingWorkers;

        YT_TLOG_INFO("Looking for new completed partitions")
            .With("PartitionCount", flowView->Feedback->PartitionJobStatuses.size());

        ui64 foundOk = 0;
        ui64 foundGracefulRebalance = 0;
        const auto& layout = flowView->State->ExecutionSpec->Layout;

        for (const auto& [partitionId, partitionJobStatus] : flowView->Feedback->PartitionJobStatuses) {
            auto& currentJobStatus = partitionJobStatus->CurrentJobStatus;
            if (!currentJobStatus || !currentJobStatus->IsFinished) {
                continue;
            }

            // Graceful-shutdown finish: try to move the partition to the pending target
            // worker. If no target is set or the target has gone, fall through — the old
            // job is then dropped by RemoveFailedJobs below and the balancer reschedules.
            if (currentJobStatus->Error.FindMatching(NFlow::EErrorCode::GracefulShutdown)) {
                auto jobPtr = layout->Jobs.FindPtr(currentJobStatus->JobId);
                if (!jobPtr) {
                    continue;
                }
                const auto& partition = GetOrCrash(layout->Partitions, (*jobPtr)->PartitionId);

                auto* eph = flowView->EphemeralState->Partitions.FindPtr(partition->PartitionId);
                if (!eph || !(*eph)->PendingGracefulRebalanceWorkerAddress.has_value()) {
                    continue;
                }
                auto targetWorkerIt = flowView->State->Workers.find(*(*eph)->PendingGracefulRebalanceWorkerAddress);
                if (targetWorkerIt == flowView->State->Workers.end()) {
                    // The move can no longer be honored; CancelInvalidGracefulRebalances drops
                    // the intent before the next job is created.
                    continue;
                }

                (*eph)->ClearGracefulRebalance();

                const auto& workerGroup = GetOrCrash(Spec_->Computations, partition->ComputationId)->WorkerGroup;
                auto balancerSpec = GetOrDefault(DynamicSpec_->JobManager->WorkerGroupOverride, workerGroup, DynamicSpec_->JobManager);
                if (balancerSpec->BalancerType == EJobBalancerType::CpuAware) {
                    if (!waitingWorkers) {
                        waitingWorkers = CollectWorkersWaitingForStartupResources(flowView);
                    }

                    if (waitingWorkers->contains(targetWorkerIt->first)) {
                        continue;
                    }
                }

                YT_TLOG_INFO("Graceful rebalance: recreating job on target worker")
                    .With("JobId", currentJobStatus->JobId)
                    .With("PartitionId", partition->PartitionId)
                    .With("ComputationId", partition->ComputationId)
                    .With("TargetWorkerAddress", targetWorkerIt->second->RpcAddress);

                NBalancer::RemoveJobKeepingMetrics(flowView, currentJobStatus->JobId, EJobFinishReason::Rebalanced);

                auto newJob = New<TJob>();
                newJob->JobId = TJobId(TGuid::Create());
                newJob->Generation = TUniqueSeqNo(Context_->VersionProvider->GenerateVersion().Underlying());
                newJob->WorkerAddress = targetWorkerIt->second->RpcAddress;
                newJob->WorkerIncarnationId = targetWorkerIt->second->IncarnationId;
                newJob->PartitionId = partition->PartitionId;
                layout->CreateJob(newJob);
                ++foundGracefulRebalance;
                continue;
            }

            if (!currentJobStatus->Error.IsOK()) {
                // Other errors are handled by RemoveFailedJobs below.
                continue;
            }

            ++foundOk;
            if (auto jobPtr = layout->Jobs.FindPtr(currentJobStatus->JobId)) {
                const auto& job = *jobPtr;
                if (auto partitionPtr = layout->Partitions.FindPtr(job->PartitionId)) {
                    const auto& partition = *partitionPtr;
                    EPartitionState newState;
                    if (partition->State == EPartitionState::Executing) {
                        newState = EPartitionState::Completing;
                    } else if (partition->State == EPartitionState::Completing) {
                        newState = EPartitionState::Completed;
                    } else if (partition->State == EPartitionState::Interrupting) {
                        newState = EPartitionState::Interrupted;
                    } else {
                        THROW_ERROR_EXCEPTION("Partition is already completed")
                            .With("partition_id", partition->PartitionId)
                            .With("computation_id", partition->ComputationId)
                            .With("partition_state", partition->State);
                    }
                    YT_TLOG_EVENT(PublicControllerLogger, NLogging::ELogLevel::Info, "Job completed")
                        .With("JobId", currentJobStatus->JobId)
                        .With("PartitionId", partitionId)
                        .With("ComputationId", partition->ComputationId);
                    layout->UpdatePartition(job->PartitionId, newState, currentJobStatus->Epoch, currentJobStatus->UpdateTime);
                }
            }
        }

        YT_TLOG_INFO("Check completed partitions")
            .With("New", foundOk)
            .With("GracefulRebalance", foundGracefulRebalance);
        SucceededJobsCounter_.Increment(foundOk);
    }

    void RemoveFailedJobs(const TFlowViewPtr& flowView) override
    {
        YT_TLOG_INFO("Looking for failed jobs")
            .With("CheckedPartitionsCount", flowView->Feedback->PartitionJobStatuses.size());
        ui64 foundError = 0;
        const auto& layout = flowView->State->ExecutionSpec->Layout;

        for (const auto& [partitionId, partitionJobStatus] : flowView->Feedback->PartitionJobStatuses) {
            auto& currentJobStatus = partitionJobStatus->CurrentJobStatus;
            if (!currentJobStatus || !currentJobStatus->IsFinished || !layout->Jobs.contains(currentJobStatus->JobId)) {
                continue;
            }
            if (currentJobStatus->Error.FindMatching(EErrorCode::PartitionKeyLimitExceeded)) {
                continue;
            }
            if (!currentJobStatus->Error.IsOK()) {
                if (currentJobStatus->Error.FindMatching(NFlow::EErrorCode::GracefulShutdown)) {
                    // A graceful-shutdown finish that CheckCompletedPartitions did not re-create
                    // (e.g. the move target is gone, or the pending target was already cleared).
                    // This is not a failure: drop the finished job so the balancer reschedules it,
                    // without logging an error, counting a failure or applying the failure backoff.
                    YT_TLOG_INFO("Removing gracefully finished job")
                        .With("JobId", currentJobStatus->JobId)
                        .With("PartitionId", partitionId)
                        .With("ComputationId", GetOrCrash(layout->Partitions, partitionId)->ComputationId);
                    NBalancer::RemoveJobKeepingMetrics(flowView, currentJobStatus->JobId, EJobFinishReason::Rebalanced);
                    continue;
                }
                foundError += 1;
                YT_TLOG_EVENT(PublicControllerLogger, NLogging::ELogLevel::Error, "Job failed")
                    .With("JobId", currentJobStatus->JobId)
                    .With("PartitionId", partitionId)
                    .With("ComputationId", GetOrCrash(layout->Partitions, partitionId)->ComputationId)
                    .With(currentJobStatus->Error);
                NBalancer::RemoveJobKeepingMetrics(flowView, currentJobStatus->JobId, EJobFinishReason::Failed);

                auto partitionState = flowView->EphemeralState->GetPartitionState(partitionId);
                partitionState->PreviousJobFailInstant = partitionJobStatus->CurrentJobStatusUpdateTime;
                partitionState->PreviousJobFailError = currentJobStatus->Error;
            }
        }

        YT_TLOG_INFO("Finished removing failed jobs")
            .With("Failed", foundError)
            .With("CheckedPartitionsCount", flowView->Feedback->PartitionJobStatuses.size());
        FailedJobsCounter_.Increment(foundError);
    }

    bool CheckPipelineStopped(const TFlowViewPtr& flowView) override
    {
        return CheckUnitedStreamState(flowView, EStreamState::Drained);
    }

    bool CheckUnitedStreamState(const TFlowViewPtr& flowView, EStreamState required) const
    {
        const auto& state = flowView->State;
        auto check = [&] (const auto& stream) {
            return state->ExecutionSpec->GetEpoch() == stream->Epoch && stream->State >= required;
        };
        if (Spec_->ExperimentalProgressMode == EProgressMode::InflightWindows) {
            return state->Progress && !state->ExecutionSpec->Layout->GetUpdated() && check(state->Progress->UnitedStream->Progress);
        }
        return check(state->TraverseData->UnitedStream);
    }

    std::optional<TDuration> GetTimeSinceSynced(const TFlowViewPtr& flowView)
    {
        if (!UnitedStreamLastEpoch_.has_value()) {
            return std::nullopt;
        }

        if (UnitedStreamLastEpoch_.value().first != flowView->State->ExecutionSpec->GetEpoch()) {
            return std::nullopt;
        }

        return TInstant::Now() - UnitedStreamLastEpoch_.value().second;
    }

    bool CheckPipelineCompleted(const TFlowViewPtr& flowView) override
    {
        if (!CheckUnitedStreamState(flowView, EStreamState::Completed)) {
            return false;
        }

        for (const auto& [_, partition] : flowView->State->ExecutionSpec->Layout->Partitions) {
            if (partition->State != EPartitionState::Completed && partition->State != EPartitionState::Interrupted) {
                return false;
            }
        }

        return true;
    }

    void RemoveLostJobs(const TFlowViewPtr& flowView) override
    {
        NProfiling::TWallTimer timer;
        YT_TLOG_INFO("Looking for lost jobs")
            .With("CheckedPartitionsCount", flowView->Feedback->PartitionJobStatuses.size());

        ui64 removed = 0;
        const auto& layout = flowView->State->ExecutionSpec->Layout;

        auto removeLostJob = [&] (const TJobPtr& job, const std::string& lostReasonTags) {
            auto jobId = job->JobId;
            auto& partition = GetOrCrash(layout->Partitions, job->PartitionId);
            auto error = TError(
                "Job is lost because worker is lost; "
                "possible reasons: stopping by deploying system, OOM, segfault, assertion failure; "
                "check your deploying system metrics, coredump directory, stderr of worker "
                "(JobId: %v, PartitionId: %v, ComputationId: %v, %v)",
                jobId,
                partition->PartitionId,
                partition->ComputationId,
                lostReasonTags);
            YT_TLOG_EVENT(PublicControllerLogger, NLogging::ELogLevel::Error, "")
                .With(error);
            removed++;
            NBalancer::RemoveJobKeepingMetrics(flowView, jobId, EJobFinishReason::LostWorker);

            auto partitionState = flowView->EphemeralState->GetPartitionState(job->PartitionId);
            partitionState->PreviousJobFailInstant = TInstant::Seconds(flowView->State->CurrentTimestamp.Underlying());
            partitionState->PreviousJobFailError = std::move(error);
        };

        for (const auto& [partitionId, partitionJobStatus] : flowView->Feedback->PartitionJobStatuses) {
            if (!partitionJobStatus->CurrentJobId) {
                continue;
            }
            const auto& jobId = *partitionJobStatus->CurrentJobId;
            auto jobIt = layout->Jobs.find(jobId);
            if (jobIt == layout->Jobs.end()) {
                YT_TLOG_WARNING("Unknown jobId in PartitionJobStatuses")
                    .With("JobId", jobId);
                continue;
            }
            if (partitionJobStatus->CurrentJobStatusUpdateTime + DynamicSpec_->JobManager->LostJobTimeout < flowView->Feedback->UpdateTime) {
                removeLostJob(jobIt->second, Format("Reason: Timeout, LastJobStatusUpdateTime: %v, Timeout: %v", partitionJobStatus->CurrentJobStatusUpdateTime, DynamicSpec_->JobManager->LostJobTimeout));
            }
        }

        std::vector<TJobPtr> allJobs;
        allJobs.reserve(layout->Jobs.size());
        for (const auto& [jobId, job] : layout->Jobs) {
            allJobs.push_back(job);
        }

        for (const auto& job : allJobs) {
            const auto worker = GetOrDefault(flowView->State->Workers, job->WorkerAddress, nullptr);
            if (!worker) {
                removeLostJob(job, "Reason: UnknownWorker");
            } else if (worker->IncarnationId != job->WorkerIncarnationId) {
                auto reasonTags = Format("Reason: WorkerIncarnationMismatch, WorkerIdentifyingString: %v, JobWorkerIncarnationId: %v",
                    worker->GetIdentifyingString(),
                    job->WorkerIncarnationId);
                removeLostJob(job, reasonTags);
            }
        }

        YT_TLOG_INFO("Finished removing lost jobs")
            .With("Removed", removed)
            .With("CheckedPartitionsCount", flowView->Feedback->PartitionJobStatuses.size())
            .With("Duration", timer.GetElapsedTime());
        LostJobsCounter_.Increment(removed);
    }

    void DoPartitioning(const TFlowViewPtr& flowView) override
    {
        const auto& layout = flowView->State->ExecutionSpec->Layout;
        ui64 executing = 0;
        ui64 completing = 0;
        ui64 interrupting = 0;
        ui64 total = 0;
        for (const auto& [_, partition] : layout->Partitions) {
            total += 1;
            if (partition->State == EPartitionState::Executing) {
                executing += 1;
            }
            if (partition->State == EPartitionState::Completing) {
                completing += 1;
            }
            if (partition->State == EPartitionState::Interrupting) {
                interrupting += 1;
            }
        }
        YT_TLOG_INFO("Started partitioning")
            .With("Workers", flowView->State->Workers.size())
            .With("ComputationControllers", ComputationControllers_.size())
            .With("Partitions", total)
            .With("Executing", executing)
            .With("Completing", completing)
            .With("Interrupting", interrupting);


        ssize_t oldUpdated = layout->GetUpdated();
        PartitioningCoordinator_->DoPartitioning(flowView);
        ssize_t updated = layout->GetUpdated() - oldUpdated;

        const auto& partitionJobStatuses = flowView->Feedback->PartitionJobStatuses;
        TDuration maxTimeSinceOk = TDuration::Zero();

        auto now = TInstant::Seconds(flowView->State->CurrentTimestamp.Underlying());
        for (const auto& [partitionId, partition] : layout->Partitions) {
            if (partition->State == EPartitionState::Executing || partition->State == EPartitionState::Completing || partition->State == EPartitionState::Interrupting) {
                auto partitionJobStatusIt = partitionJobStatuses.find(partitionId);
                if (partitionJobStatusIt == partitionJobStatuses.end()) {
                    maxTimeSinceOk = std::max(maxTimeSinceOk, now - partition->StateTimestamp);
                    continue;
                }
                auto& ephemeralPartitionState = flowView->EphemeralState->Partitions[partitionId];
                if (!ephemeralPartitionState) {
                    ephemeralPartitionState = New<TPartitionEphemeralState>();
                }
                const auto& status = partitionJobStatusIt->second;
                if (status->CurrentJobStatus && status->CurrentJobStatus->Error.IsOK() &&
                    (Spec_->ExperimentalProgressMode == EProgressMode::InflightWindows
                            ? !status->CurrentJobStatus->StreamReports.empty()
                            : static_cast<bool>(status->CurrentJobStatus->FromPartitionTraverseData)))
                {
                    ephemeralPartitionState->LastOkTime = status->CurrentJobStatusUpdateTime;
                }
                maxTimeSinceOk = std::max(maxTimeSinceOk, now - ephemeralPartitionState->LastOkTime);
            }
        }
        maxTimeSinceOk = std::min(maxTimeSinceOk, LastPartitionOkTimeInf);
        MaxTimeSincePartitionOkGauge_.Update(maxTimeSinceOk.Seconds());

        YT_TLOG_INFO("Finished partitioning")
            .With("Mutations", updated);
        PartitioningMutationsCounter_.Increment(updated);
    }

    // The worker re-reads FinishAfterCurrentEpoch from the spec delivered with every
    // heartbeat, so dropping the intent before the job reaches its next epoch boundary keeps
    // the job running instead of costing a shutdown and a reschedule.
    void CancelInvalidGracefulRebalances(const TFlowViewPtr& flowView) override
    {
        for (const auto& [partitionId, partitionState] : flowView->EphemeralState->Partitions) {
            const auto& targetWorkerAddress = partitionState->PendingGracefulRebalanceWorkerAddress;
            if (!targetWorkerAddress || flowView->State->Workers.contains(*targetWorkerAddress)) {
                continue;
            }

            YT_TLOG_INFO("Graceful rebalance cancelled: target worker has gone")
                .With("PartitionId", partitionId)
                .With("TargetWorkerAddress", *targetWorkerAddress);

            partitionState->ClearGracefulRebalance();
        }
    }

    void DistributeJobs(const TFlowViewPtr& flowView) override
    {
        EnsureResourceInstances(flowView);
        const auto& layout = flowView->State->ExecutionSpec->Layout;
        ui64 executing = 0;
        ui64 completing = 0;
        ui64 interrupting = 0;
        ui64 total = 0;
        for (const auto& [_, partition] : layout->Partitions) {
            total += 1;
            if (partition->State == EPartitionState::Executing) {
                executing += 1;
            }
            if (partition->State == EPartitionState::Completing) {
                completing += 1;
            }
            if (partition->State == EPartitionState::Interrupting) {
                interrupting += 1;
            }
        }
        YT_TLOG_INFO("Started job distributions")
            .With("Workers", flowView->State->Workers.size())
            .With("Partitions", total)
            .With("Executing", executing)
            .With("Completing", completing)
            .With("Interrupting", interrupting);

        // The minimum-worker requirement must hold for each used worker group independently:
        // counting all workers misses the case where a group has no workers of its own (its
        // computations cannot run) while the overall worker count looks healthy. The required count
        // is taken from the group's override when present, so it can be tuned per worker group (set
        // it to 0 for a group that is allowed to run with no workers).
        bool hasInsufficientWorkers = false;
        std::optional<THashSet<std::string>> waitingWorkers;
        for (const auto& [workerGroup, balanceSynchronizer] : BalanceSynchronizers_) {
            const TDynamicJobManagerGroupSpec* groupJobManagerSpec = DynamicSpec_->JobManager.Get();
            if (auto* overrideSpec = DynamicSpec_->JobManager->WorkerGroupOverride.FindPtr(workerGroup)) {
                groupJobManagerSpec = overrideSpec->Get();
            }

            bool cpuAwareBalancer = groupJobManagerSpec->BalancerType == EJobBalancerType::CpuAware;
            if (cpuAwareBalancer && !waitingWorkers) {
                waitingWorkers = CollectWorkersWaitingForStartupResources(flowView);
            }

            const auto minimumWorkerCount = groupJobManagerSpec->MinimumWorkerCount;
            ui64 workersInGroup = 0;
            for (const auto& [address, worker] : flowView->State->Workers) {
                if (NBalancer::WorkerBelongsToGroup(worker, workerGroup) &&
                    (!cpuAwareBalancer || !waitingWorkers->contains(address)))
                {
                    ++workersInGroup;
                }
            }

            const auto& errorState = GetOrCrash(InsufficientWorkersErrorStates_, workerGroup);
            if (workersInGroup < minimumWorkerCount) {
                hasInsufficientWorkers = true;
                auto error = workerGroup.Underlying().empty()
                    ? TError("Too few workers (Count: %v, Required: %v)",
                        workersInGroup,
                        minimumWorkerCount)
                    : TError("Too few workers in worker group %Qv (Count: %v, Required: %v)",
                        workerGroup.Underlying(),
                        workersInGroup,
                        minimumWorkerCount);
                errorState->SetError(std::move(error));
                YT_TLOG_EVENT(PublicControllerLogger, NLogging::ELogLevel::Error, "Too few workers in worker group")
                    .With("WorkerGroup", workerGroup)
                    .With("Count", workersInGroup)
                    .With("Required", minimumWorkerCount);
            } else {
                errorState->ClearError();
            }
        }
        if (hasInsufficientWorkers) {
            return StopAllJobs(flowView);
        }

        THashMap<TComputationId, i64> keyCountCaps;
        THashMap<TComputationId, i64> keyCountOwners;
        THashSet<TComputationId> drainingKeyCountComputations;
        for (const auto& [id, controller] : ComputationControllers_) {
            const auto staticParameters = DynamicPointerCast<TPartitioningSpec>(controller->GetParametersBase());
            if (staticParameters && staticParameters->KeyCountPartitioning->Enable) {
                const auto parameters = DynamicPointerCast<TDynamicPartitioningSpec>(controller->GetDynamicParametersBase());
                keyCountCaps[id] = parameters->GetPartitionCountBounds().second;
                keyCountOwners[id] = 0;
            }
        }
        for (const auto& [_, partition] : layout->Partitions) {
            if (partition->State == EPartitionState::Interrupting && keyCountCaps.contains(partition->ComputationId)) {
                drainingKeyCountComputations.insert(partition->ComputationId);
            }
        }

        auto updateKeyCountOwners = [&] (const auto& partition, TJobId jobId, i64 delta) {
            if (auto* count = keyCountOwners.FindPtr(partition->ComputationId)) {
                const auto* feedback = flowView->Feedback->PartitionJobStatuses.FindPtr(partition->PartitionId);
                const auto status = feedback ? (*feedback)->CurrentJobStatus : nullptr;
                if (!status || status->JobId != jobId || !status->IsFinished) {
                    *count += delta;
                }
            }
        };

        ssize_t stopCount = 0;
        auto stopJob = [&] (const auto& partition) {
            updateKeyCountOwners(partition, *partition->CurrentJobId, -1);
            stopCount++;
            NBalancer::RemoveJobKeepingMetrics(flowView, partition->CurrentJobId.value(), EJobFinishReason::Rebalanced);

            auto partitionState = flowView->EphemeralState->GetPartitionState(partition->PartitionId);
            partitionState->PreviousRebalancingInstant = TInstant::Seconds(flowView->State->CurrentTimestamp.Underlying());
        };
        ssize_t gracefulStopCount = 0;
        auto gracefulStopJob = [&] (const auto& partition, const std::string& targetWorkerAddress) {
            // Signal the worker to finish after the current epoch gracefully.
            // The new job will be created in CheckCompletedPartitions once the current job finishes.
            gracefulStopCount++;
            auto partitionState = flowView->EphemeralState->GetPartitionState(partition->PartitionId);
            partitionState->PendingGracefulRebalanceWorkerAddress = targetWorkerAddress;
            partitionState->PreviousRebalancingInstant = TInstant::Seconds(flowView->State->CurrentTimestamp.Underlying());

            partitionState->DynamicPartitionSpec->FinishAfterCurrentEpoch = true;

            YT_TLOG_INFO("Graceful rebalance initiated")
                .With("PartitionId", partition->PartitionId)
                .With("TargetWorkerAddress", targetWorkerAddress);
        };
        ssize_t createCount = 0;
        auto createJob = [&] (const auto& partitionId, const auto& worker) {
            if (flowView->EphemeralState->KeyCountPartitioningBlockedComputations.contains(
                GetOrCrash(layout->Partitions, partitionId)->ComputationId))
            {
                return;
            }
            const auto& partition = GetOrCrash(layout->Partitions, partitionId);
            if (const auto* cap = keyCountCaps.FindPtr(partition->ComputationId)) {
                if (GetOrCrash(keyCountOwners, partition->ComputationId) >= *cap ||
                    (partition->State != EPartitionState::Interrupting && drainingKeyCountComputations.contains(partition->ComputationId)))
                {
                    return;
                }
            }
            // A partition without a dynamic partition spec never reaches the worker: the heartbeat
            // response omits its job, which then dies by the status timeout with a misleading
            // "worker is lost" error. Name the real problem instead.
            const auto* partitionState = flowView->EphemeralState->Partitions.FindPtr(partitionId);
            if (!partitionState || !(*partitionState)->DynamicPartitionSpec->ComputationPartitionSpec) {
                if (partition->SourceKey) {
                    // A restored source owner waits for its first discovery result.
                    return;
                }
                YT_TLOG_EVENT(PublicControllerLogger, NLogging::ELogLevel::Error, "Creating job for a partition without dynamic partition spec; the job cannot start until the spec appears")
                    .With("PartitionId", partitionId)
                    .With("ComputationId", GetOrCrash(layout->Partitions, partitionId)->ComputationId);
            }
            ++createCount;
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->Generation = TUniqueSeqNo(Context_->VersionProvider->GenerateVersion().Underlying());
            job->WorkerAddress = worker->RpcAddress;
            job->WorkerIncarnationId = worker->IncarnationId;
            job->PartitionId = partitionId;
            layout->CreateJob(job);
            updateKeyCountOwners(partition, job->JobId, +1);
        };

        for (const auto& [jobId, job] : layout->Jobs) {
            auto partition = GetOrCrash(layout->Partitions, job->PartitionId);
            auto worker = GetOrDefault(flowView->State->Workers, job->WorkerAddress, nullptr);
            if (!worker) {
                THROW_ERROR_EXCEPTION("Worker not found")
                    .With("job_id", jobId)
                    .With("partition_id", job->PartitionId)
                    .With("worker_address", job->WorkerAddress)
                    .With("worker_incarnation_id", job->WorkerIncarnationId);
            }
            if (worker->IncarnationId != job->WorkerIncarnationId) {
                THROW_ERROR_EXCEPTION("Worker incarnation mismatch")
                    .With("job_id", jobId)
                    .With("partition_id", job->PartitionId)
                    .With("worker_address", job->WorkerAddress)
                    .With("worker_incarnation_id", job->WorkerIncarnationId)
                    .With("actual_worker_incarnation_id", worker->IncarnationId);
            }
            updateKeyCountOwners(partition, jobId, +1);
        }

        const auto jobManagerSpec = DynamicSpec_->JobManager;
        THashSet<TWorkerGroupId> workerGroups;
        for (const auto& [workerGroup, _] : BalanceSynchronizers_) {
            workerGroups.insert(workerGroup);
        }
        NBalancer::PruneBalancerGroups(flowView, workerGroups);
        for (const auto& [workerGroup, balanceSynchronizer] : BalanceSynchronizers_) {
            const auto groupJobBalancerSpec = GetOrDefault(jobManagerSpec->WorkerGroupOverride, workerGroup, jobManagerSpec);
            auto rebalanceResult = balanceSynchronizer->DoBalance(
                flowView,
                ComputationControllers_,
                groupJobBalancerSpec,
                GetTimeSinceSynced(flowView),
                DynamicSpec_->TargetState);
            if (rebalanceResult.SequenceId) {
                flowView->EphemeralState->MaxAppliedBalancerSequenceIds[workerGroup] = *rebalanceResult.SequenceId;
            }

            // Partitions to be moved gracefully.
            THashMap<TPartitionId, std::string> gracefulMovePartitions;
            if (groupJobBalancerSpec->GracefulMove) {
                // Build a map of partitions being moved: partitionId -> target worker address.
                // A partition is being moved when there is both a Del and an Add action for it.
                for (const auto& rebalanceAction : rebalanceResult.Actions) {
                    if (rebalanceAction.Type == NBalancer::ERebalanceActionType::Add) {
                        const auto& partition = flowView->State->ExecutionSpec->Layout->Partitions.at(rebalanceAction.PartitionId);
                        if (partition->CurrentJobId.has_value()) {
                            // There is an existing job for this partition, so this Add is paired with a Del.
                            gracefulMovePartitions[rebalanceAction.PartitionId] = rebalanceAction.WorkerAddress;
                        }
                    }
                }
            }

            for (const auto& rebalanceAction : rebalanceResult.Actions) {
                if (rebalanceAction.Type == NBalancer::ERebalanceActionType::Add) {
                    if (gracefulMovePartitions.contains(rebalanceAction.PartitionId)) {
                        // This Add is handled gracefully: the new job will be created in CheckCompletedPartitions.
                        continue;
                    }
                    YT_ASSERT(flowView->State->Workers.contains(rebalanceAction.WorkerAddress));
                    createJob(rebalanceAction.PartitionId, flowView->State->Workers.at(rebalanceAction.WorkerAddress));
                } else {
                    const auto& partition = flowView->State->ExecutionSpec->Layout->Partitions.at(rebalanceAction.PartitionId);
                    auto it = gracefulMovePartitions.find(rebalanceAction.PartitionId);
                    if (it != gracefulMovePartitions.end()) {
                        gracefulStopJob(partition, it->second);
                    } else {
                        stopJob(partition);
                    }
                }
            }

            for (const auto& preloadAction : rebalanceResult.PreloadResourceActions) {
                auto* worker = flowView->State->Workers.FindPtr(preloadAction.WorkerAddress);
                auto* existingSpec = layout->WorkerSpecs.FindPtr(preloadAction.WorkerAddress);
                // A spec of a previous incarnation of the address does not apply to the current one:
                // start a new spec, do not copy its resources.
                bool existingSpecIsVoid = existingSpec && worker &&
                    (*existingSpec)->WorkerIncarnationId &&
                    *(*existingSpec)->WorkerIncarnationId != (*worker)->IncarnationId;
                auto workerSpec = existingSpec && !existingSpecIsVoid ? CloneYsonStruct(*existingSpec) : New<TWorkerSpec>();
                if (preloadAction.Type == NBalancer::ERebalanceActionType::Add) {
                    if (workerSpec->PreloadResources.insert(preloadAction.ResourceId).second) {
                        workerSpec->PreloadRequestTimes[preloadAction.ResourceId] = TInstant::Now();
                    }
                } else {
                    workerSpec->PreloadResources.erase(preloadAction.ResourceId);
                    workerSpec->PreloadRequestTimes.erase(preloadAction.ResourceId);
                }
                if (worker) {
                    workerSpec->WorkerIncarnationId = (*worker)->IncarnationId;
                }
                layout->WorkerSpecs.insert_or_assign(preloadAction.WorkerAddress, std::move(workerSpec));
            }
        }

        EnsureResourceInstances(flowView);
        BalanceSnapshotPending_ = true;

        YT_TLOG_INFO("Finished job distributions")
            .With("Mutations", createCount + stopCount + gracefulStopCount)
            .With("GracefulStops", gracefulStopCount);
        DistributingMutationsCounter_.Increment(createCount + stopCount + gracefulStopCount);
    }

    void StopAllJobs(const TFlowViewPtr& flowView) override
    {
        NProfiling::TWallTimer timer;
        const auto& layout = flowView->State->ExecutionSpec->Layout;
        // Actually it seems to be safe to iterate over layout->Jobs and remove jobs right in the loop.
        // But on the other hand it's hard to prove, so better to extract IDs before removal.
        // Unfortunately GetKeys does not work here, so extract manually.
        std::vector<TJobId> jobIds;
        jobIds.reserve(layout->Jobs.size());
        for (const auto& [jobId, job] : layout->Jobs) {
            jobIds.emplace_back(jobId);
        }
        for (const auto& jobId : jobIds) {
            NBalancer::RemoveJobKeepingMetrics(flowView, jobId, EJobFinishReason::Stopped);
        }
        YT_TLOG_INFO("Stopped all jobs")
            .With("JobCount", jobIds.size())
            .With("Duration", timer.GetElapsedTime());
    }

    const THashMap<TComputationId, IComputationControllerPtr>& GetComputationControllers() const override
    {
        return ComputationControllers_;
    }

    TJobManagerStatePtr GetState() override
    {
        for (const auto& [computationId, controller] : ComputationControllers_) {
            controller->Sync();
            for (const auto& [_, source] : GetOrCrash(Connectors_, computationId).Sources) {
                source->Sync();
            }
            for (const auto& [_, sink] : GetOrCrash(Connectors_, computationId).Sinks) {
                sink->Sync();
            }
        }
        const auto& legacySinkStates = PartitioningCoordinator_->Sync();
        return StateManager_->Sync(legacySinkStates);
    }

    void Commit(const TFlowViewPtr& flowView) override
    {
        PartitioningCoordinator_->Commit();
        for (const auto& [computationId, controller] : ComputationControllers_) {
            const auto& watermark = flowView->State->ExecutionSpec->WatermarkState->GetValue();
            controller->UpdateWatermarkState(watermark);
            for (const auto& [_, sink] : GetOrCrash(Connectors_, computationId).Sinks) {
                sink->UpdateWatermarkState(watermark);
            }
            controller->Commit();
            for (const auto& [_, source] : GetOrCrash(Connectors_, computationId).Sources) {
                source->Commit();
            }
            for (const auto& [_, sink] : GetOrCrash(Connectors_, computationId).Sinks) {
                sink->Commit();
            }
        }
        if (BalanceSnapshotPending_) {
            BalanceSnapshotPending_ = false;
            // Iterations without DistributeJobs may still carry partitions from an older spec.
            const auto& jobManagerSpec = DynamicSpec_->JobManager;
            for (const auto& [workerGroup, balanceSynchronizer] : BalanceSynchronizers_) {
                const auto groupSpec = GetOrDefault(jobManagerSpec->WorkerGroupOverride, workerGroup, jobManagerSpec);
                if (groupSpec->BalancerType == EJobBalancerType::CpuAware && groupSpec->AsyncBalancing) {
                    balanceSynchronizer->Push(flowView, ComputationControllers_, groupSpec);
                }
            }
        }
        if (PendingProgressFacts_) {
            NProfiling::TWallTimer commitTimer;
            WindowProgressTracker_->Commit();
            WindowProgressCommitTime_.Record(commitTimer.GetElapsedTime());
            AggregateInflightPointsGauge_.Update(WindowProgressTracker_->GetAggregatePointCount());
            RawInflightPointsGauge_.Update(WindowProgressTracker_->GetRawPointCount());
            PendingProgressFacts_.reset();
        }
    }

private:
    struct TProgressFacts
    {
        i64 Epoch = -1;
        NTransactionClient::TTimestamp ObservedAt;
        THashMap<TComputationId, TComputationProgressObservation> Computations;
    };

    const TJobManagerContextPtr Context_;
    const TPipelineSpecPtr Spec_;
    const TJobManagerStatePtr State_;
    const TStateManagerPtr StateManager_;
    const IPipelineAuthenticatorPtr PipelineAuthenticator_;

    TDynamicPipelineSpecPtr DynamicSpec_;

    const IResourceManagerPtr ResourceManager_;

    THashMap<TComputationId, IComputationControllerPtr> ComputationControllers_;
    THashMap<TComputationId, NPartitioning::TComputationConnectorControllers> Connectors_;
    THashMap<TComputationId, TSourceWatermarkDiagnostics> SourceWatermarkDiagnostics_;
    NPartitioning::TPartitioningCoordinatorPtr PartitioningCoordinator_;
    std::unique_ptr<TWindowProgressTracker> WindowProgressTracker_;

    std::optional<TProgressFacts> PendingProgressFacts_;
    THashMap<TWorkerGroupId, IStatusErrorStatePtr> InsufficientWorkersErrorStates_;

    struct TResourceControllerEntry
    {
        IResourceControllerPtr Controller;
        IStatusErrorStatePtr TargetRevisionError;
    };

    THashMap<TResourceId, TResourceControllerEntry> ResourceControllers_;

    NProfiling::TProfiler Profiler_;
    NProfiling::TCounter FailedJobsCounter_;
    NProfiling::TCounter SucceededJobsCounter_;
    NProfiling::TCounter LostJobsCounter_;
    NProfiling::TCounter PartitioningMutationsCounter_;
    NProfiling::TCounter DistributingMutationsCounter_;
    NProfiling::TGauge MaxTimeSincePartitionOkGauge_;
    NProfiling::TGauge RawInflightPointsGauge_;
    NProfiling::TGauge AggregateInflightPointsGauge_;
    NProfiling::TEventTimer AggregateProgressTime_;
    NProfiling::TEventTimer WindowProgressProcessTime_;
    NProfiling::TEventTimer WindowProgressCommitTime_;

    THashMap<TWorkerGroupId, NBalancer::IBalanceAsyncSynchronizerPtr> BalanceSynchronizers_;
    bool BalanceSnapshotPending_ = false;

    std::optional<std::pair<i64, TInstant>> UnitedStreamLastEpoch_;
    THashMap<TComputationId, TSystemTimestamp> ReadAlignmentEventWatermarks_;

private:
    void StopControllers()
    {
        auto error = TError(NYT::EErrorCode::Canceled, "Job manager destroyed");
        for (const auto& [_, connectors] : Connectors_) {
            for (const auto& [_, source] : connectors.Sources) {
                source->Stop(error);
            }
            for (const auto& [_, sink] : connectors.Sinks) {
                sink->Stop(error);
            }
        }
        for (const auto& [_, controller] : ComputationControllers_) {
            controller->Stop(error);
        }
        for (const auto& [_, entry] : ResourceControllers_) {
            entry.Controller->Stop(error);
        }
    }

    TResourceManagerContextPtr CreateResourceManagerContext()
    {
        auto context = New<TResourceManagerContext>();
        context->PipelineAuthenticator = PipelineAuthenticator_;
        context->ClientsCache = Context_->ClientsCache;
        context->PipelinePath = Context_->PipelinePath;
        context->Logger = Logger().WithTag("Manager", "Resource");
        context->Invoker = Context_->MainCycleInvoker;
        context->Profiler = WithPipelineRelatedTags(ControllerProfiler());
        context->StatusProfiler = Context_->StatusProfiler->WithPrefix("/resource_manager");
        context->IsController = true;
        context->Computations = Spec_->Computations;
        return context;
    }

    NProfiling::TProfiler WithPipelineRelatedTags(NProfiling::TProfiler profiler)
    {
        return profiler
            .WithRequiredTag("pipeline_path", Context_->PipelinePath.GetPath())
            .WithRequiredTag("pipeline_cluster", *Context_->PipelinePath.GetCluster());
    }
};

IJobManagerPtr CreateJobManager(TJobManagerContextPtr context, TPipelineSpecPtr spec, TDynamicPipelineSpecPtr dynamicSpec, TJobManagerStatePtr initialState, IPipelineAuthenticatorPtr pipelineAuthenticator)
{
    return New<TJobManager>(std::move(context), std::move(spec), std::move(dynamicSpec), std::move(initialState), std::move(pipelineAuthenticator));
}

} // namespace NYT::NFlow::NController
