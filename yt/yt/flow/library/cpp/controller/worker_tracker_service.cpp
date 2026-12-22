#include "worker_tracker_service.h"

#include "controller.h"
#include "private.h"
#include "worker.h"
#include "worker_tracker.h"

#include <yt/yt/flow/library/cpp/common/authenticator.h>
#include <yt/yt/flow/library/cpp/common/controller/worker_tracker_service_proxy.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_status.h>

#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/ytree/ypath_proxy.h>

#include <yt/yt/build/build.h>

#include <yt/yt/library/orchid/orchid_ypath_service.h>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

using namespace NOrchid;
using namespace NRpc;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

using NConcurrency::WaitFor;
using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

class TWorkerTrackerService
    : public TServiceBase
{
public:
    TWorkerTrackerService(
        IControllerPtr controller,
        IWorkerTrackerPtr workerTracker,
        IInvokerPtr invoker,
        IChannelFactoryPtr channelFactory,
        IPipelineAuthenticatorPtr authenticator)
        : NRpc::TServiceBase(
            std::move(invoker),
            TWorkerTrackerServiceProxy::GetDescriptor(),
            ControllerLogger(),
            TServiceOptions{
                .Authenticator = authenticator->CreateSelfRpcAuthenticator(),
            })
        , Controller_(std::move(controller))
        , WorkerTracker_(std::move(workerTracker))
        , WorkerChannelFactory_(authenticator->CreateSelfCredentialsInjectingChannelFactory(channelFactory))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Handshake));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Heartbeat));
    }

private:
    const IControllerPtr Controller_;
    const IWorkerTrackerPtr WorkerTracker_;
    const IChannelFactoryPtr WorkerChannelFactory_;

private:
    void CheckWorkerNodeIncarnationId(const TNodeInfoBase& workerNodeInfo)
    {
        try {
            auto ypathService = CreateOrchidYPathService(TOrchidOptions{.Channel = WorkerChannelFactory_->CreateChannel(workerNodeInfo.RpcAddress)});
            auto orchidRequestResult = WaitFor(ExecuteVerb(ypathService, TYPathProxy::Get(TYPath("/node_info/incarnation_id"))));
            THROW_ERROR_EXCEPTION_UNLESS(orchidRequestResult.IsOK(), "Cannot fetch worker node incarnation id via provided rpc address");
            auto actualIncarnationId = ConvertTo<TIncarnationId>(TYsonStringBuf(orchidRequestResult.Value()->value()));
            if (actualIncarnationId != workerNodeInfo.IncarnationId) {
                THROW_ERROR_EXCEPTION("Worker node incarnation ids mismatch")
                    .With("actual_incarnation_id", actualIncarnationId)
                    .With("expected_incarnation_id", workerNodeInfo.IncarnationId);
            }
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Worker node incarnation id check failed")
                .With(ex)
                .With("worker_identifying_string", workerNodeInfo.GetIdentifyingString());
        }
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, Handshake)
    {
        auto workerNodeInfo = FromProto<TNodeInfoBase>(request->node_info());

        auto workerGroups = FromProto<std::vector<TWorkerGroupId>>(request->worker_groups());
        THashMap<std::string, ssize_t> workerCapabilities;
        for (const auto& capability : request->worker_capabilities()) {
            EmplaceOrCrash(workerCapabilities, capability.key(), capability.value());
        }

        context->AnnotateRequest()
            .With("WorkerIdentifyingString", workerNodeInfo.GetIdentifyingString())
            .With("WorkerBuildVersion", workerNodeInfo.BuildVersion)
            .With("WorkerGroups", workerGroups)
            .With("WorkerCapabilities", workerCapabilities);

        CheckWorkerNodeIncarnationId(workerNodeInfo);

        const auto workerInfo = WorkerTracker_->RegisterWorker(workerNodeInfo, std::move(workerGroups), std::move(workerCapabilities));

        context->AnnotateResponse()
            .With("ConnectionIncarnationId", workerInfo.ConnectionIncarnationId);

        ToProto(response->mutable_connection_incarnation_id(), workerInfo.ConnectionIncarnationId);

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, Heartbeat)
    {
        TInstant prepareStart = TInstant::Now();

        const auto& workerAddress = request->worker_rpc_address();
        const auto connectionIncarnationId = FromProto<NWorker::TIncarnationId>(request->connection_incarnation_id());
        const auto& heartbeatSeqNo = request->heartbeat_seq_no();

        context->AnnotateRequest()
            .With("Worker", workerAddress)
            .With("ConnectionIncarnationId", connectionIncarnationId);

        TFlowViewPtr flowView;
        try {
            flowView = Controller_->GetFlowViewKeeper()->GetFlowView();
        } catch (const std::exception& ex) {
            auto error = TError(ex);
            if (error.FindMatching(NFlow::EErrorCode::FlowViewKeeperIsNotInitialized)) {
                YT_TLOG_WARNING("Sending empty heartbeat response since flow view keeper is not initialized yet")
                    .With(ex);
                WorkerTracker_->HandleWorkerHeartbeat(workerAddress, connectionIncarnationId, heartbeatSeqNo, {});
                context->Reply();
                return;
            } else {
                throw;
            }
        }

        const auto flowWorker = GetOrDefault(flowView->State->Workers, workerAddress, nullptr);
        TInstant gatherStatusesStart = TInstant::Now();
        THashMap<TJobId, TJobStatusPtr> statuses;
        TWorkerStatusPtr workerStatus;
        if (flowWorker) {
            for (auto& job : *request->mutable_running_jobs()) {
                TJobId jobId;
                FromProto(&jobId, job.job_id());
                try {
                    ValidateJobStatus(job);
                    statuses[jobId] = New<TJobStatus>(std::move(job));
                } catch (const std::exception& ex) {
                    // Job would be dropped anyway after LostJobTimeout.
                    YT_TLOG_EVENT(PublicControllerLogger, NLogging::ELogLevel::Error, "Job sent invalid status, ignored")
                        .With("WorkerAddress", workerAddress)
                        .With("JobId", jobId)
                        .With(ex);
                }
            }
            workerStatus = ConvertTo<TWorkerStatusPtr>(TYsonStringBuf(request->worker_status()));
        }
        const auto gatherStatusesDuration = TInstant::Now() - gatherStatusesStart;
        const auto statusesSize = statuses.size();

        const auto registerStatusesStart = TInstant::Now();
        const auto workerInfo = WorkerTracker_->HandleWorkerHeartbeat(
            workerAddress,
            connectionIncarnationId,
            heartbeatSeqNo,
            [&] (const TWorkerInfo& worker) {
                if (flowWorker && flowWorker->IncarnationId == worker.IncarnationId) {
                    for (auto& [jobId, status] : statuses) {
                        try {
                            Controller_->RegisterJobStatus(jobId, std::move(status));
                        } catch (const std::exception& ex) {
                            Controller_->EnsureIsLeader();
                            YT_TLOG_EVENT(PublicControllerLogger, NLogging::ELogLevel::Error, "Failed to register job status")
                                .With("WorkerAddress", workerAddress)
                                .With("JobId", jobId)
                                .With(ex);
                        }
                    }
                    try {
                        Controller_->RegisterWorkerStatus(workerAddress, std::move(workerStatus));
                    } catch (const std::exception& ex) {
                        Controller_->EnsureIsLeader();
                        YT_TLOG_EVENT(PublicControllerLogger, NLogging::ELogLevel::Error, "Failed to register worker status")
                            .With("WorkerAddress", workerAddress)
                            .With(ex);
                    }
                }
            });
        const auto registerStatusesDuration = TInstant::Now() - registerStatusesStart;
        TDuration prepareDuration = TInstant::Now() - prepareStart;

        const auto& flowCoreTarget = flowView->State->ExecutionSpec->FlowCoreTarget->GetValue().Underlying();
        if (!flowCoreTarget.empty() && flowCoreTarget != workerInfo.FlowCoreVersion) {
            response->set_flow_core_target_mismatch(flowCoreTarget);
        }

        if (flowWorker && flowWorker->IncarnationId == workerInfo.IncarnationId) {
            TInstant collectSpecUpdateStart = TInstant::Now();
            auto executionSpecVersions = ConvertTo<TExecutionSpecVersionsPtr>(TYsonStringBuf(request->execution_spec_versions()));
            TExecutionSpecPtr executionSpecUpdate;
            std::vector<TPersistedStateStorageRow<std::string>> stateUpdate;
            try {
                std::tie(executionSpecUpdate, stateUpdate) = PrepareExecutionSpecUpdate(flowView->State->ExecutionSpec, executionSpecVersions);
            } catch (const std::exception& ex) {
                if (TError(ex).FindMatching(NFlow::EErrorCode::PersistedStateSnapshotOutdated)) {
                    context->Reply(TError(NRpc::EErrorCode::Unavailable, "Flow view changed while preparing heartbeat")
                            .With(ex));
                    return;
                }
                throw;
            }
            // TODO(mikari): filter job leases?
            response->set_execution_spec(ToProto(ConvertToYsonString(executionSpecUpdate)));
            for (const auto& src : stateUpdate) {
                auto* dst = response->add_state_update();
                dst->set_sequence_id(src.SequenceId.Underlying());
                dst->set_name(src.Name);
                dst->set_key_left(src.KeyLeft);
                dst->set_key_right(src.KeyRight);
                dst->set_value(src.Value);
            }
            TDuration collectSpecUpdateDuration = TInstant::Now() - collectSpecUpdateStart;
            ssize_t stateUpdateSize = stateUpdate.size();

            TInstant setDynamicSpec = TInstant::Now();
            if (const auto* jobIds = flowView->EphemeralState->WorkerIncarnationsJobs.FindPtr(flowWorker->IncarnationId)) {
                for (const auto& jobId : *jobIds) {
                    const auto& partitionId = GetOrCrash(flowView->State->ExecutionSpec->Layout->Jobs, jobId)->PartitionId;
                    if (const auto* partitionState = flowView->EphemeralState->Partitions.FindPtr(partitionId);
                        partitionState && (*partitionState)->DynamicPartitionSpec->ComputationPartitionSpec)
                    {
                        auto* jobDynamicComputationPartitionSpec = response->add_jobs_dynamic_computation_partition_specs();
                        ToProto(jobDynamicComputationPartitionSpec->mutable_job_id(), jobId);
                        jobDynamicComputationPartitionSpec->set_spec(ToProto(ConvertToYsonString((*partitionState)->DynamicPartitionSpec)));
                    }
                }
            }
            const auto& executionSpec = flowView->State->ExecutionSpec;
            for (const auto& [instanceId, instance] : executionSpec->Layout->ResourceInstances) {
                if (instance->WorkerAddress != workerAddress || instance->WorkerIncarnationId != workerInfo.IncarnationId) {
                    continue;
                }
                auto spec = New<TResourceInstanceDynamicSpec>();
                spec->DynamicResourceSpec = GetOrDefault(
                    executionSpec->DynamicPipelineSpec->GetValue()->Resources,
                    instance->ResourceId,
                    New<TDynamicResourceSpec>());
                spec->TargetRevision = GetOrDefault(executionSpec->ResourceTargetRevisions->GetValue(), instance->ResourceId);
                if (auto workerSpec = executionSpec->Layout->WorkerSpecs.FindPtr(workerAddress)) {
                    spec->Preload = (*workerSpec)->PreloadResources.contains(instance->ResourceId);
                }
                auto* item = response->add_resources_dynamic_specs();
                ToProto(item->mutable_resource_instance_id(), instanceId);
                item->set_spec(ToProto(ConvertToYsonString(spec)));
            }
            TDuration setDynamicSpecDuration = TInstant::Now() - setDynamicSpec;

            response->set_message_transfering_info(ToProto(ConvertToYsonString(flowView->EphemeralState->MessageTransferingInfo)));

            context->Reply();

            YT_TLOG_INFO("Worker heartbeat timings")
                .With("PrepareDuration", prepareDuration)
                .With("CollectSpecUpdateDuration", collectSpecUpdateDuration)
                .With("StateUpdateSize", stateUpdateSize)
                .With("GatherStatusesDuration", gatherStatusesDuration)
                .With("StatusesSize", statusesSize)
                .With("SetDynamicSpecDuration", setDynamicSpecDuration)
                .With("RegisterStatusesDuration", registerStatusesDuration);
        } else {
            context->Reply();
        }
    }
};

IServicePtr CreateWorkerTrackerService(
    IControllerPtr controller,
    IWorkerTrackerPtr workerTracker,
    IInvokerPtr invoker,
    IChannelFactoryPtr channelFactory,
    IPipelineAuthenticatorPtr authenticator)
{
    return New<TWorkerTrackerService>(
        std::move(controller),
        std::move(workerTracker),
        std::move(invoker),
        std::move(channelFactory),
        std::move(authenticator));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
