#include "worker.h"

#include <yt/yt/flow/library/cpp/distributed_throttler/service_proxy.h>

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/helpers.h>
#include <yt/yt/core/rpc/retrying_channel.h>

#include <util/datetime/uptime.h>

namespace NYT::NFlow::NDistributedThrottler {

using namespace NConcurrency;

using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

TAdaptiveThrottlerWorker::TAdaptiveThrottlerWorker(
    TThrottlerId id,
    NRpc::IChannelPtr controllerChannel,
    IInvokerPtr serializedInvoker,
    const TDynamicThrottlerSpecPtr& spec,
    NProfiling::TProfiler profiler)
    : Id_(std::move(id))
    , ParticipantId_(ToString(TGuid::Create()))
    , ControllerChannel_(std::move(controllerChannel))
    , AdmissionPool_(New<TInputAdmissionPool>(
        serializedInvoker,
        NLogging::TLogger("FlowThrottlerAdmission").WithTag("ThrottlerId", Id_),
        BIND(&TAdaptiveThrottlerWorker::StartHeartbeats, MakeWeak(this)),
        profiler))
    , ReportControlRpcError_(BIND(&TInputAdmissionPool::SetControlRpcError, MakeWeak(AdmissionPool_))
            .Via(serializedInvoker))
    , Executor_(New<TPeriodicExecutor>(
        serializedInvoker,
        BIND(&TAdaptiveThrottlerWorker::SendHeartbeat, MakeWeak(this)),
        TPeriodicExecutorOptions{
            .Period = spec->Adaptive->HeartbeatPeriod,
            .DelayMode = EPeriodicExecutorDelayMode::FromPreviousStart,
        }))
{
    profiler.AddFuncGauge("/allocated_rate", AdmissionPool_, [pool = AdmissionPool_.Get()] {
        return pool->GetAllocatedRate();
    });
    UpdateConfig(spec);
}

TAdaptiveThrottlerWorker::~TAdaptiveThrottlerWorker()
{
    YT_UNUSED_FUTURE(Executor_->Stop());
}

void TAdaptiveThrottlerWorker::UpdateConfig(const TDynamicThrottlerSpecPtr& spec)
{
    AdmissionPool_->Reconfigure(spec);
    RpcSettings_.Store(TRpcSettings{
        .Timeout = spec->RpcTimeout,
        .Channel = NRpc::CreateRetryingChannel(
            spec->RetryingChannel,
            ControllerChannel_,
            BIND([report = ReportControlRpcError_] (const TError& error) {
                if (!NRpc::IsRetriableError(error)) {
                    return false;
                }
                report.Run(error);
                return true;
            })),
    });
    Executor_->SetPeriod(spec->Adaptive->HeartbeatPeriod);
}

void TAdaptiveThrottlerWorker::Stop(TError error)
{
    AdmissionPool_->SetError(std::move(error));
    YT_UNUSED_FUTURE(Executor_->Stop());
}

bool TAdaptiveThrottlerWorker::IsStopped() const
{
    return AdmissionPool_->GetFailureFuture().IsSet();
}

void TAdaptiveThrottlerWorker::StartHeartbeats()
{
    Executor_->Start();
    if (IsStopped()) {
        // A concurrent removal may have already stopped the executor.
        YT_UNUSED_FUTURE(Executor_->Stop());
    }
}

void TAdaptiveThrottlerWorker::SendHeartbeat()
{
    if (IsStopped()) {
        return;
    }
    try {
        auto settings = RpcSettings_.Load();
        TDistributedThrottlerServiceProxy proxy(settings.Channel);
        if (SessionId_.empty()) {
            auto handshake = proxy.AdaptiveHandshake();
            handshake->SetTimeout(settings.Timeout);
            handshake->set_throttler_id(Id_);
            handshake->set_worker_id(ParticipantId_);
            auto response = WaitFor(handshake->Invoke())
                .ValueOrThrow();
            ReportControlRpcError_.Run({});
            if (IsStopped()) {
                return;
            }
            SessionId_ = response->session_id();
        }

        auto request = proxy.AdaptiveHeartbeat();
        request->SetTimeout(settings.Timeout);
        request->set_throttler_id(Id_);
        request->set_worker_id(ParticipantId_);
        request->set_session_id(SessionId_);
        request->set_sequence(++Sequence_);
        for (const auto& sample : AdmissionPool_->SampleProgress()) {
            auto* entry = request->add_samples();
            entry->set_client_id(sample.ClientId);
            entry->set_computation_id(sample.ComputationId);
            entry->set_class_id(sample.ClassId);
            entry->set_priority(sample.Priority);
            entry->set_admitted(sample.Admitted);
            entry->set_active(sample.Active);
            entry->set_quota_limited(sample.QuotaLimited);
            if (sample.UnmetImmediateDemand > 0) {
                entry->set_unmet_immediate_demand(sample.UnmetImmediateDemand);
            }
            if (sample.NeedsWholeToken) {
                entry->set_needs_whole_token(true);
            }
        }
        auto sent = Uptime();
        auto response = WaitFor(request->Invoke())
            .ValueOrThrow();
        ReportControlRpcError_.Run({});
        if (response->handshake_required()) {
            SessionId_.clear();
            AdmissionPool_->ApplyRate(TDuration::Max(), 0, {}, {});
            return;
        }
        AdmissionPool_->ApplyRate(
            sent + FromProto<TDuration>(response->lease_timeout()),
            YT_OPTIONAL_FROM_PROTO(*response, rate),
            FromProto<THashMap<TQuotaClassId, double>>(response->class_weights()),
            FromProto<THashMap<std::string, double>>(response->client_weights()));
    } catch (const std::exception& ex) {
        Stop(TError(ex));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDistributedThrottler
