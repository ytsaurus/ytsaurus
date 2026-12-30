#include "companion_service.h"

#include "batch_callbacks.h"
#include "codec.h"
#include "job.h"
#include "job_registry.h"
#include "profiling.h"
#include "resource_store.h"

#include "private.h"

#include <yt/yt/flow/library/cpp/misc/cpu_accounting.h>

#include <yt/yt/flow/library/cpp/companion/client/batch_codec.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_proxy.h>

#include <yt/yt/flow/library/cpp/companion/proto/companion_service.pb.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/net/address.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/rpc/dispatcher.h>
#include <yt/yt/core/rpc/message.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/library/profiling/sensor.h>

#include <util/network/address.h>

#include <util/system/getpid.h>

namespace NYT::NFlow::NCompanionServer {

using namespace NRpc;

using NProto::NCompanion::TReqOrderedSourceExecute;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

bool IsLocalConnectorPeer(TStringBuf endpoint)
{
    // The YT bus formats Unix socket peers as unix:// paths or unnamed addresses.
    if (endpoint.StartsWith("unix://")) {
        return true;
    }

    endpoint.SkipPrefix("tcp://");
    auto peerOrError = NNet::TNetworkAddress::TryParse(endpoint);
    if (!peerOrError.IsOK()) {
        return false;
    }

    const auto& peer = peerOrError.Value();
    if (NAddr::IsLoopback(NAddr::TOpaqueAddr(peer.GetSockAddr()))) {
        return true;
    }

    // A dual-stack listener may report an IPv4 peer as a mapped IPv6 address.
    if (peer.IsIP6()) {
        const auto& address = reinterpret_cast<const sockaddr_in6*>(peer.GetSockAddr())->sin6_addr;
        return IN6_IS_ADDR_V4MAPPED(&address) && address.s6_addr[12] == 127;
    }
    return false;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

void InitializeResponseMetrics(NProto::NCompanion::TResponseMetrics* metrics)
{
    // Parity with the Python companion, whose reporter also leaves this zero.
    metrics->set_allocated_bytes(0);
    // ProcessBatch fills the CPU time measured around the batch on success.
    metrics->set_cpu_time_ns(0);
}

//! Result of one serialized batch invocation.
struct TBatchOutcome
{
    NProto::NCompanion::EResponseStatus Status = NProto::NCompanion::RS_OK;
    ui64 CpuTimeNs = 0;
};

int ValidatePartitionIndex(int partitionIndex)
{
    THROW_ERROR_EXCEPTION_IF(partitionIndex < 0, "Invalid ordered source partition index");

    return partitionIndex;
}

void ValidateReadLimit(TStringBuf name, i64 value, i64 limit)
{
    if (value <= 0 || value > limit) {
        THROW_ERROR_EXCEPTION("Invalid %v: expected 1 to %v, actual %v",
            name,
            limit,
            value);
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TCompanionService
    : public TServiceBase
{
public:
    TCompanionService(
        TPipeline pipeline,
        TCompanionServerContextPtr context,
        const NProfiling::TSolomonRegistryPtr& registry)
        : TServiceBase(
            context->Invoker,
            NCompanion::TCompanionProxy::GetDescriptor(),
            CompanionServerLogger())
        , Context_(std::move(context))
        , Pipeline_(std::move(pipeline))
        , CompanionInfoPayload_(Pipeline_.BuildCompanionInfoPayload())
        , JobRegistry_(New<TJobRegistry>(GetDefaultInvoker()))
        , Profiler_(New<TCompanionProfiler>(JobRegistry_, registry))
        , ResourceStore_(New<TResourceStore>(
            Pipeline_.GetResourceClassNames(),
            GetDefaultInvoker(),
            Profiler_->GetResourceProfiler()))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ProcessBatch));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ProcessBatchWithCallbacks)
                .SetStreamingEnabled(true)
                .SetCancelable(true));
        // The worker heartbeat reads a prebuilt payload even when all processing threads are busy.
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CompanionInfo)
                .SetInvoker(NRpc::TDispatcher::Get()->GetLightInvoker()));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PutJob));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RemoveJob));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ListJobs));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ResourceExecute));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(OrderedSourceExecute)
                .SetCancelable(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetJfr));
    }

private:
    const TCompanionServerContextPtr Context_;
    const TPipeline Pipeline_;
    const NYson::TYsonString CompanionInfoPayload_;
    const TJobRegistryPtr JobRegistry_;
    const TCompanionProfilerPtr Profiler_;
    const TResourceStorePtr ResourceStore_;

    void ValidateComputationHosted(const TComputationId& computationId)
    {
        THROW_ERROR_EXCEPTION_UNLESS(Pipeline_.HasComputation(computationId),
            "Computation %Qv is not registered in this companion",
            computationId);
    }

    TJobPtr CreateJob(
        const TJobId& jobId,
        const TComputationId& computationId,
        const NProto::NCompanion::TJobInfo& jobInfo,
        const TComputationCountersPtr& counters)
    {
        ValidateComputationHosted(computationId);
        return New<TJob>(
            jobId,
            computationId,
            jobInfo,
            ResourceStore_,
            Profiler_->GetComputationProfiler(computationId),
            counters,
            Context_,
            Pipeline_.CreateBatchProcessor(jobId, computationId, jobInfo));
    }

    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, ProcessBatch);
    DECLARE_RPC_SERVICE_METHOD_VIA_MESSAGES(
        NProto::NCompanion::TReqProcessBatch,
        NProto::NCompanion::TRspProcessBatch,
        ProcessBatchWithCallbacks);
    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, CompanionInfo);
    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, PutJob);
    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, RemoveJob);
    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, ListJobs);
    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, ResourceExecute);
    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, OrderedSourceExecute);
    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, GetJfr);

    void DoProcessBatch(const TCtxProcessBatchPtr& context, bool withCallbacks);
};

DEFINE_RPC_SERVICE_METHOD(TCompanionService, ProcessBatch)
{
    DoProcessBatch(context, /*withCallbacks*/ false);
}

DEFINE_RPC_SERVICE_METHOD(TCompanionService, ProcessBatchWithCallbacks)
{
    DoProcessBatch(context, /*withCallbacks*/ true);
}

void TCompanionService::DoProcessBatch(const TCtxProcessBatchPtr& context, bool withCallbacks)
{
    auto* request = &context->Request();
    auto* response = &context->Response();
    auto requestMessage = context->GetRequestMessage();
    const auto requestBodySize = NRpc::GetMessageBodySize(requestMessage);
    NCompanion::ValidateCompanionBatchRpcSize(requestBodySize, request->Attachments(), Context_->MaxBatchRpcSize);

    auto jobId = FromProto<TJobId>(request->job_id());
    auto computationId = TComputationId(request->computation_id());
    context->AnnotateRequest()
        .With("JobId", jobId)
        .With("ComputationId", computationId)
        .With("MessageCount", request->messages_size())
        .With("TimerCount", request->timers_size());

    // An abandoned request must not register a job nobody will remove, and
    // there is no point running the batch for it either.
    if (context->IsCanceled()) {
        context->Reply(TError(NYT::EErrorCode::Canceled, "Request is canceled"));
        return;
    }

    *response->mutable_request_id() = request->request_id();
    *response->mutable_job_id() = request->job_id();

    InitializeResponseMetrics(response->mutable_metrics());

    // Validate before creating lifetime-scoped per-computation sensors.
    ValidateComputationHosted(computationId);

    NProfiling::TWallTimer requestTimer;
    TComputationCountersPtr counters;
    std::optional<TJobRegistry::TJobExecution> execution;
    if (!request->has_job_info()) {
        execution = JobRegistry_->AcquireJob(jobId);
        if (execution) {
            counters = execution->Job->GetCounters();
        }
    }
    if (!counters) {
        counters = Profiler_->GetComputationCounters(computationId);
    }

    counters->RequestCount.Increment();
    counters->RequestSize.Record(requestBodySize + NRpc::GetTotalMessageAttachmentSize(requestMessage));
    counters->RequestMessageCount.Record(request->messages_size());
    counters->RequestTimerCount.Record(request->timers_size());
    counters->RequestVisitCount.Record(request->visits_size());
    auto timerGuard = Finally([&] {
        counters->RequestDuration.Record(requestTimer.GetElapsedTime());
    });
    auto responseStatus = NProto::NCompanion::RS_ERROR;
    auto responseGuard = Finally([&] {
        counters->ProfileResponse(responseStatus);
    });

    if (request->has_job_info()) {
        // Recovery can recreate a resource object under the same wire reference.
        // Replace the job so Init acquires the current resource instances.
        counters->JobRecreationCount.Increment();
        JobRegistry_->PutJob(CreateJob(jobId, computationId, request->job_info(), counters));
        execution = JobRegistry_->AcquireJob(jobId);
    }
    if (!execution) {
        // The worker retries with the job info attached: this process was
        // restarted, or a re-forked fan-out sibling is serving the channel.
        responseStatus = NProto::NCompanion::RS_JOB_NOT_FOUND;
        response->set_status(NProto::NCompanion::RS_JOB_NOT_FOUND);
        context->Reply();
        return;
    }

    const auto& job = execution->Job;
    job->ProfileRequestStates(*request);

    // Count queued callbacks too: a timed-out RPC may be retried while its
    // original handler is still running, and both must keep using the same
    // serializing invoker.
    auto releaseGuard = Finally([&] {
        JobRegistry_->ReleaseJob(jobId);
    });

    // Run on the per-job-id invoker: it admits one batch at a time
    // (a plain mutex would be held across user code that may WaitFor
    // and migrate threads) and, unlike anything owned by the job
    // instance, survives job replacement by a retry carrying job info.
    // NB: User-code and decode failures escape as RPC errors (parity with
    // the Java and Python companions): the worker absorbs them with retries
    // and sees the error text. Missing jobs and unavailable resources are reported in-band.
    // The CPU time is measured inside the serialized callback, so an
    // overlapping retry cannot skew it and the value is complete before
    // the batch future is set.
    auto outcome = NConcurrency::WaitFor(
        BIND([
            job = execution->Job,
            dynamicSpec = execution->DynamicSpec,
            jobId,
            Logger = Logger,
            context,
            invoker = Context_->Invoker,
            withCallbacks,
            request,
            response
        ] () -> TBatchOutcome {
            // Validate exact references after this batch reaches the head of the
            // per-job queue. A lifecycle command may advance a resource while
            // the batch waits behind an earlier invocation.
            auto unavailableResourceIds = job->FindUnavailableResources();
            if (!unavailableResourceIds.empty()) {
                YT_TLOG_DEBUG("Companion resource bindings are unavailable, rejecting batch")
                    .With("JobId", jobId)
                    .With("ResourceIds", unavailableResourceIds);
                return {.Status = NProto::NCompanion::RS_RESOURCE_NOT_INITIALIZED};
            }

            TBatchCallbacksPtr callbacks;
            if (withCallbacks) {
                callbacks = New<TBatchCallbacks>(context, invoker);
                context->SubscribeCanceled(BIND_NO_PROPAGATE(&TBatchCallbacks::Abort, MakeWeak(callbacks)).Via(invoker));
            }
            auto abort = Finally([&] {
                if (callbacks) {
                    callbacks->Abort(TError(NYT::EErrorCode::Canceled, "Batch processing stopped"));
                }
            });
            bool processed = false;
            auto cpuTime = RunWithCpuAccounting([&] {
                processed = job->ProcessBatch(
                    *request,
                    dynamicSpec,
                    response->mutable_data(),
                    request->Attachments(),
                    &response->Attachments(),
                    callbacks);
            });
            if (callbacks) {
                callbacks->Finish();
                abort.Release();
            }
            if (!processed) {
                // A lifecycle command advanced a resource between the check
                // above and the job's own acquisition.
                YT_TLOG_DEBUG("Companion resources are not initialized, rejecting batch")
                    .With("JobId", jobId);
                return {.Status = NProto::NCompanion::RS_RESOURCE_NOT_INITIALIZED};
            }
            return {.Status = NProto::NCompanion::RS_OK, .CpuTimeNs = cpuTime.NanoSeconds()};
        })
            .AsyncVia(execution->Invoker)
            .Run())
        .ValueOrThrow();
    response->set_status(outcome.Status);
    if (outcome.Status == NProto::NCompanion::RS_OK) {
        response->mutable_metrics()->set_cpu_time_ns(outcome.CpuTimeNs);
        counters->RequestCpuTime.Add(TDuration::MicroSeconds(outcome.CpuTimeNs / 1000));
        NCompanion::ValidateCompanionBatchRpcSize(
            response->ByteSizeLong(),
            response->Attachments(),
            Context_->MaxBatchRpcSize);
        job->ProfileResponseStates(response->data());
    }

    responseStatus = outcome.Status;
    context->Reply();
}

DEFINE_RPC_SERVICE_METHOD(TCompanionService, CompanionInfo)
{
    context->AnnotateRequest();

    response->set_payload(CompanionInfoPayload_.ToString());
    response->set_status(NProto::NCompanion::RS_OK);
    context->Reply();
}

DEFINE_RPC_SERVICE_METHOD(TCompanionService, PutJob)
{
    auto jobId = FromProto<TJobId>(request->job_id());
    auto computationId = TComputationId(request->computation_id());
    context->AnnotateRequest()
        .With("JobId", jobId)
        .With("ComputationId", computationId);

    // An abandoned request must not register a job nobody will remove.
    if (context->IsCanceled()) {
        context->Reply(TError(NYT::EErrorCode::Canceled, "Request is canceled"));
        return;
    }

    *response->mutable_request_id() = request->request_id();
    *response->mutable_job_id() = request->job_id();

    InitializeResponseMetrics(response->mutable_metrics());
    JobRegistry_->PutJob(
        CreateJob(jobId, computationId, request->job_info(), Profiler_->GetComputationCounters(computationId)),
        /*allowReconfigure*/ true);
    response->set_status(NProto::NCompanion::RS_OK);

    context->Reply();
}

DEFINE_RPC_SERVICE_METHOD(TCompanionService, RemoveJob)
{
    auto jobId = FromProto<TJobId>(request->job_id());
    context->AnnotateRequest()
        .With("JobId", jobId);

    *response->mutable_request_id() = request->request_id();
    *response->mutable_job_id() = request->job_id();

    JobRegistry_->RemoveJob(jobId);
    response->set_status(NProto::NCompanion::RS_OK);

    context->Reply();
}

DEFINE_RPC_SERVICE_METHOD(TCompanionService, ListJobs)
{
    context->AnnotateRequest();

    *response->mutable_request_id() = request->request_id();
    ToProto(response->mutable_job_ids(), JobRegistry_->ListJobIds());
    response->set_process_id(GetPID());
    response->set_status(NProto::NCompanion::RS_OK);

    context->AnnotateResponse()
        .With("JobCount", response->job_ids_size());
    context->Reply();
}

DEFINE_RPC_SERVICE_METHOD(TCompanionService, ResourceExecute)
{
    auto resourceId = TResourceId(request->resource_id());
    auto command = static_cast<NCompanion::ECompanionResourceCommand>(request->command());
    context->AnnotateRequest()
        .With("ResourceId", resourceId)
        .With("Command", command);

    *response->mutable_request_id() = request->request_id();

    auto argument = request->has_argument()
        ? NYson::TYsonString(FromProto<TString>(request->argument()))
        : NYson::TYsonString();

    // The store maps user-code failures to in-band statuses; the future fails
    // only on companion bugs, surfacing as an RPC error the worker retries.
    auto outcome = NConcurrency::WaitFor(
        ResourceStore_->Execute(resourceId, command, argument))
        .ValueOrThrow();

    Profiler_->ProfileResourceExecute(command, outcome.Status);
    response->set_status(static_cast<NProto::NCompanion::EResourceExecuteStatus>(outcome.Status));
    if (!outcome.Error.IsOK()) {
        ToProto(response->mutable_error(), outcome.Error);
    }
    context->Reply();
}

DEFINE_RPC_SERVICE_METHOD(TCompanionService, OrderedSourceExecute)
{
    context->AnnotateRequest()
        .With("ConnectorClass", request->connector_class())
        .With("Operation", static_cast<int>(request->operation_case()));

    // The bus sets this attribute from the accepted socket's peer address.
    auto peerAddress = context->GetEndpointAttributes().Get<std::string>("address", "");

    THROW_ERROR_EXCEPTION_UNLESS(IsLocalConnectorPeer(peerAddress), NRpc::EErrorCode::AuthenticationError, "OrderedSourceExecute requires a local peer");

    *response->mutable_request_id() = request->request_id();
    try {
        THROW_ERROR_EXCEPTION_UNLESS(request->IsInitialized() && request->ByteSizeLong() <= TReqOrderedSourceExecute::MAX_BYTES, "Invalid ordered source request");

        const auto* factory = Pipeline_.FindOrderedSourceFactory(request->connector_class());
        if (!factory) {
            THROW_ERROR_EXCEPTION("Ordered source class %Qv is not registered in this companion",
                request->connector_class());
        }

        auto createSource = [&] {
            auto source = factory->Run(TOrderedSourceContext{
                .SourceIdentity = {request->source_identity().begin(), request->source_identity().end()},
                .Parameters = NYTree::ConvertToNode(NYson::TYsonStringBuf(request->parameters()))->AsMap(),
            });

            if (!source) {
                THROW_ERROR_EXCEPTION("Ordered source factory for class %Qv returned a null source",
                    request->connector_class());
            }

            if (source->IsReplayStable()) {
                response->set_replay_stable(true);
            }
            return source;
        };

        switch (request->operation_case()) {
            case TReqOrderedSourceExecute::kListPartitions: {
                auto* result = response->mutable_list_partitions();
                for (auto partitionIndex : createSource()->ListPartitions()) {
                    result->add_partition_indexes(partitionIndex);
                }
                break;
            }

            case TReqOrderedSourceExecute::kDescribePartition: {
                const auto& input = request->describe_partition();
                TOrderedSourcePartitionQuery query{
                    .PartitionIndex = ValidatePartitionIndex(input.partition_index()),
                    .Finite = input.finite(),
                };
                if (input.has_read_start_token()) {
                    THROW_ERROR_EXCEPTION_UNLESS(query.Finite, "Invalid ordered source read start token");

                    query.ReadStartToken = input.read_start_token();
                }

                auto description = createSource()->DescribePartition(query);
                if (query.Finite) {
                    THROW_ERROR_EXCEPTION_UNLESS(description.ReadStartToken, "Finite ordered source description is missing a read start token");

                    THROW_ERROR_EXCEPTION_IF(query.ReadStartToken && description.ReadStartToken != query.ReadStartToken, "Ordered source returned a different read start token");
                } else {
                    THROW_ERROR_EXCEPTION_IF(description.ReadStartToken, "Streaming ordered source returned an unexpected read start token");
                }

                auto* result = response->mutable_describe_partition();
                result->set_consumer_offset(description.ConsumerOffset);
                result->set_available_from(description.AvailableFrom);
                if (description.EndOffset) {
                    result->set_end_offset(*description.EndOffset);
                }
                if (description.ReadStartToken) {
                    result->set_read_start_token(*description.ReadStartToken);
                }
                break;
            }

            case TReqOrderedSourceExecute::kRead: {
                const auto& input = request->read();
                TOrderedSourceReadRequest readRequest{
                    .PartitionIndex = ValidatePartitionIndex(input.partition_index()),
                    .FromOffset = input.from_offset(),
                    .MaxRows = input.max_rows(),
                    .MaxBytes = input.max_bytes(),
                };
                if (input.has_until_offset_exclusive()) {
                    readRequest.UntilOffsetExclusive = input.until_offset_exclusive();
                }
                bool validRange = readRequest.FromOffset >= 0 &&
                    (!readRequest.UntilOffsetExclusive || *readRequest.UntilOffsetExclusive >= readRequest.FromOffset);

                THROW_ERROR_EXCEPTION_UNLESS(validRange, "Invalid ordered source read range");

                ValidateReadLimit("MaxRows", readRequest.MaxRows, TReqOrderedSourceExecute::MAX_ROWS);
                ValidateReadLimit("MaxBytes", readRequest.MaxBytes, TReqOrderedSourceExecute::MAX_BYTES);
                auto batch = createSource()->Read(readRequest);
                if (!batch.Records.empty()) {
                    // Keep row encoding and RPC reply serialization off the pool shared with ProcessBatch.
                    NConcurrency::SwitchTo(NRpc::TDispatcher::Get()->GetHeavyInvoker());
                }
                SerializeOrderedSourceRead(response, readRequest, batch);
                break;
            }

            case TReqOrderedSourceExecute::kAdvanceConsumer: {
                const auto& input = request->advance_consumer();
                const auto partitionIndex = ValidatePartitionIndex(input.partition_index());

                THROW_ERROR_EXCEPTION_IF(input.target_offset() < 0, "Invalid ordered source consumer target offset");

                auto confirmedOffset = createSource()->AdvanceConsumer(partitionIndex, input.target_offset());
                response->mutable_advance_consumer()->set_confirmed_offset(confirmedOffset);
                break;
            }

            default:
                THROW_ERROR_EXCEPTION("Missing ordered source operation");
        }
    } catch (const TErrorException& ex) {
        ToProto(response->mutable_error(), ex.Error());
    } catch (const std::exception& ex) {
        ToProto(response->mutable_error(), TError(ex));
    }
    LimitConnectorResponseSize(response, TReqOrderedSourceExecute::MAX_BYTES);
    context->Reply();
}

DEFINE_RPC_SERVICE_METHOD(TCompanionService, GetJfr)
{
    context->AnnotateRequest();

    response->set_status(NProto::NCompanion::RS_ERROR);
    response->set_error_message("JFR is not supported by C++ companion");
    context->Reply();
}

////////////////////////////////////////////////////////////////////////////////

IServicePtr CreateCompanionService(
    TPipeline pipeline,
    TCompanionServerContextPtr context,
    NProfiling::TSolomonRegistryPtr registry)
{
    return New<TCompanionService>(
        std::move(pipeline),
        std::move(context),
        registry);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
