#include "runtime_context.h"

#include "batch_callbacks.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>

#include <yt/yt/flow/library/cpp/companion/client/batch_callbacks.h>

#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

namespace NYT::NFlow::NCompanionServer {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NProto::NCompanion;
using NCompanion::MaxCompanionThrottlerAmount;

class TCompanionThrottler
    : public IThroughputThrottler
{
public:
    TCompanionThrottler(TThrottlerBindingPtr binding, TThrottlerId throttlerId)
        : Binding_(std::move(binding))
        , ThrottlerId_(std::move(throttlerId))
    { }

    bool Lookup() const
    {
        return GetBool(TO_LOOKUP);
    }

    TFuture<void> Throttle(i64 amount) override
    {
        return Invoke(TO_THROTTLE, amount).AsVoid();
    }

    bool TryAcquire(i64 amount) override
    {
        return GetBool(TO_TRY_ACQUIRE, amount);
    }

    i64 TryAcquireAvailable(i64 amount) override
    {
        return GetAmount(TO_TRY_ACQUIRE_AVAILABLE, amount);
    }

    void Acquire(i64 amount) override
    {
        WaitFor(Invoke(TO_ACQUIRE, amount))
            .ThrowOnError();
    }

    void Release(i64 amount) override
    {
        WaitFor(Invoke(TO_RELEASE, amount))
            .ThrowOnError();
    }

    bool IsOverdraft() override
    {
        return GetBool(TO_IS_OVERDRAFT);
    }

    i64 GetQueueTotalAmount() const override
    {
        return GetAmount(TO_GET_QUEUE_TOTAL_AMOUNT);
    }

    TDuration GetEstimatedOverdraftDuration() const override
    {
        auto response = WaitFor(Invoke(TO_GET_ESTIMATED_OVERDRAFT_DURATION))
            .ValueOrThrow();
        THROW_ERROR_EXCEPTION_UNLESS(response.has_duration_us(), "Missing throttler duration");
        return TDuration::MicroSeconds(response.duration_us());
    }

    i64 GetAvailable() const override
    {
        return GetAmount(TO_GET_AVAILABLE);
    }

private:
    const TThrottlerBindingPtr Binding_;
    const TThrottlerId ThrottlerId_;

    TFuture<TRspExecuteThrottler> Invoke(
        EThrottlerOperation operation,
        std::optional<i64> amount = std::nullopt) const
    {
        try {
            auto attempt = Binding_ ? Binding_->Load() : TThrottlerAttempt{};
            if (attempt.NoThrottlers) {
                if (operation != TO_LOOKUP) {
                    THROW_ERROR_EXCEPTION("Throttler %Qv is not configured",
                        ThrottlerId_);
                }
                TRspExecuteThrottler response;
                response.set_bool_result(false);
                return MakeFuture(std::move(response));
            }
            if (!attempt.Callbacks) {
                THROW_ERROR_EXCEPTION("Distributed throttler %Qv is not available in a companion process outside a batch or with a worker that does not support throttlers",
                    ThrottlerId_);
            }
            if (amount && (*amount < 0 || *amount > MaxCompanionThrottlerAmount)) {
                THROW_ERROR_EXCEPTION("Quota amount must be in [0, %v], got %v",
                    MaxCompanionThrottlerAmount,
                    *amount);
            }

            TReqExecuteThrottler request;
            request.set_throttler_id(ThrottlerId_.Underlying().data(), ThrottlerId_.Underlying().size());
            request.set_operation(operation);
            if (amount) {
                request.set_amount(*amount);
            }
            return attempt.Callbacks->Invoke(request);
        } catch (const std::exception& ex) {
            return MakeFuture<TRspExecuteThrottler>(TError(ex));
        }
    }

    bool GetBool(EThrottlerOperation operation, std::optional<i64> amount = std::nullopt) const
    {
        auto response = WaitFor(Invoke(operation, amount))
            .ValueOrThrow();
        THROW_ERROR_EXCEPTION_UNLESS(response.has_bool_result(), "Missing throttler boolean result");
        return response.bool_result();
    }

    i64 GetAmount(EThrottlerOperation operation, std::optional<i64> amount = std::nullopt) const
    {
        auto response = WaitFor(Invoke(operation, amount))
            .ValueOrThrow();
        THROW_ERROR_EXCEPTION_UNLESS(response.has_amount(), "Missing throttler amount");
        return response.amount();
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TCompanionRuntimeContext::RefreshBatchState(
    const TBatchInput& input,
    NYTree::IMapNodePtr dynamicParametersNode)
{
    HasCurrentTimestamp_ = input.CurrentTimestamp.has_value();
    auto watermarkState = BuildWatermarkState(input.Watermarks, input.CurrentTimestamp);
    watermarkState->AlignmentGroups = input.AlignmentGroupWatermarks;
    // An absent sequence number keeps GetEpochUniqueSeqNo() throwing, as for in-process
    // hosts that publish none.
    RefreshEpochState(
        std::move(watermarkState),
        std::move(dynamicParametersNode),
        input.EpochUniqueSeqNo);
}

void TCompanionRuntimeContext::SetThrottlerBinding(TThrottlerBindingPtr binding)
{
    ThrottlerBinding_ = std::move(binding);
}

IThroughputThrottlerPtr TCompanionRuntimeContext::GetThrottlerOrThrow(const TThrottlerId& throttlerId)
{
    if (auto throttler = TryGetThrottler(throttlerId)) {
        return throttler;
    }
    THROW_ERROR_EXCEPTION("Throttler %Qv is not configured for this client",
        throttlerId);
}

IThroughputThrottlerPtr TCompanionRuntimeContext::TryGetThrottler(const TThrottlerId& throttlerId)
{
    auto throttler = New<TCompanionThrottler>(ThrottlerBinding_, throttlerId);
    return throttler->Lookup() ? throttler : nullptr;
}

TSystemTimestamp TCompanionRuntimeContext::GetCurrentTimestamp() const
{
    THROW_ERROR_EXCEPTION_UNLESS(HasCurrentTimestamp_,
        "The epoch timestamp was not sent to the companion process");
    return TComputationRuntimeContext::GetCurrentTimestamp();
}

////////////////////////////////////////////////////////////////////////////////

TWatermarkStatePtr BuildWatermarkState(
    const THashMap<TStreamId, TStreamWatermarks>& watermarks,
    std::optional<TSystemTimestamp> currentTimestamp)
{
    auto state = New<TWatermarkState>();
    if (currentTimestamp) {
        state->CurrentTimestamp = *currentTimestamp;
    }
    for (const auto& [streamId, streamWatermarks] : watermarks) {
        auto stateWatermarks = New<TWatermarks>();
        stateWatermarks->EventWatermark = streamWatermarks.EventWatermark;
        stateWatermarks->SystemWatermark = streamWatermarks.SystemWatermark;
        state->Streams[streamId] = std::move(stateWatermarks);
    }
    return state;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
