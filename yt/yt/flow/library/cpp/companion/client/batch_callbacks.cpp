#include "batch_callbacks.h"

#include "companion_model.h"

#include <yt/yt/flow/library/cpp/common/job_throttler_factory.h>

#include <yt/yt/core/actions/cancelable_context.h>

#include <yt/yt/core/concurrency/nonblocking_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <memory>

namespace NYT::NFlow::NCompanion {

using namespace NConcurrency;
using namespace NProto::NCompanion;

////////////////////////////////////////////////////////////////////////////////

TFuture<TRspExecuteThrottler> ExecuteThrottler(
    const TCompanionThrottlerAttempt& attempt,
    const TReqExecuteThrottler& request)
{
    try {
        THROW_ERROR_EXCEPTION_UNLESS(request.IsInitialized(), "Companion throttler request is missing required fields");
        THROW_ERROR_EXCEPTION_IF(request.throttler_id().size() > MaxThrottlerIdSize, "Throttler id too long");
        const bool expired = attempt.Cancellation->IsCanceled() || attempt.SessionExit.IsSet() || TInstant::Now() >= attempt.Deadline;
        THROW_ERROR_EXCEPTION_IF(expired, "Invalid or expired companion throttler attempt");

        const auto operation = request.operation();
        const bool needsAmount = operation == TO_THROTTLE || operation == TO_TRY_ACQUIRE ||
            operation == TO_TRY_ACQUIRE_AVAILABLE || operation == TO_ACQUIRE || operation == TO_RELEASE;
        const auto amount = request.amount();
        if (request.has_amount() != needsAmount || amount < 0 || amount > MaxCompanionThrottlerAmount) {
            THROW_ERROR_EXCEPTION("Expected a non-negative amount up to %v for quota mutations only",
                MaxCompanionThrottlerAmount);
        }

        const auto& throttlerId = request.throttler_id();
        TRspExecuteThrottler response;
        if (operation == TO_LOOKUP) {
            response.set_bool_result(static_cast<bool>(attempt.Factory->TryGetClient(throttlerId)));
            return MakeFuture(std::move(response));
        }

        auto throttler = attempt.Factory->GetClientOrThrow(throttlerId);
        if (amount > 0) {
            // Leave headroom for concurrent calls and prefetching while allowing credit or debt to be reduced.
            constexpr auto MaxBalance = std::numeric_limits<i64>::max() / 2;
            const auto available = throttler->GetAvailable();
            const bool hasHeadroom = operation == TO_RELEASE
                ? available <= MaxBalance - amount
                : available >= amount - MaxBalance;
            if (!hasHeadroom) {
                THROW_ERROR_EXCEPTION("Insufficient throttler balance headroom (Available: %v, Amount: %v)",
                    available,
                    amount);
            }
        }

        switch (operation) {
            case TO_THROTTLE: {
                auto futureThrottle = throttler->Throttle(amount).WithDeadline(attempt.Deadline);
                attempt.Cancellation->PropagateTo(futureThrottle);
                return futureThrottle.Apply(BIND([] {
                    return TRspExecuteThrottler{};
                }));
            }

            case TO_TRY_ACQUIRE:
                response.set_bool_result(throttler->TryAcquire(amount));
                break;

            case TO_TRY_ACQUIRE_AVAILABLE:
                response.set_amount(throttler->TryAcquireAvailable(amount));
                break;

            case TO_ACQUIRE:
                throttler->Acquire(amount);
                break;

            case TO_RELEASE:
                throttler->Release(amount);
                break;

            case TO_IS_OVERDRAFT:
                response.set_bool_result(throttler->IsOverdraft());
                break;

            case TO_GET_AVAILABLE:
                response.set_amount(throttler->GetAvailable());
                break;

            case TO_GET_QUEUE_TOTAL_AMOUNT:
                response.set_amount(throttler->GetQueueTotalAmount());
                break;

            case TO_GET_ESTIMATED_OVERDRAFT_DURATION:
                response.set_duration_us(throttler->GetEstimatedOverdraftDuration().MicroSeconds());
                break;

            default:
                THROW_ERROR_EXCEPTION("Unknown companion throttler operation");
        }
        return MakeFuture(std::move(response));
    } catch (const std::exception& ex) {
        return MakeFuture<TRspExecuteThrottler>(TError(ex));
    }
}

////////////////////////////////////////////////////////////////////////////////

namespace {

void ServeCallbacks(
    const TCompanionProxy::TReqProcessBatchPtr& request,
    const TFuture<TCompanionProxy::TRspProcessBatchPtr>& futureReply,
    const TCompanionThrottlerAttempt& attempt)
{
    auto commands = request->GetResponseAttachmentsStream();
    auto results = request->GetRequestAttachmentsStream();
    auto ready = std::make_shared<TNonblockingQueue<ui64>>();
    // Zero wakes the reader for a command or the final RPC reply. Each call
    // reports its own completion once, even while other throttles are pending.
    auto subscribe = [&] (const TFuture<void>& future, ui64 callId) {
        future.Subscribe(BIND_NO_PROPAGATE([ready, callId] (const TError& /*error*/) {
            ready->Enqueue(callId);
        }));
    };
    auto futureCommand = commands->Read();
    subscribe(futureCommand.AsVoid(), 0);
    subscribe(futureReply.AsVoid(), 0);
    THashMap<ui64, TFuture<TRspExecuteThrottler>> pending;
    ui64 lastCallId = 0;

    // Only this fiber touches the table and the streams.
    while (true) {
        // A producer can still deliver its notification after the fiber is canceled.
        auto readyCallId = WaitForFast(ready->Dequeue().ToImmediatelyCancelable(/*propagateCancelation*/ false))
            .ValueOrThrow();
        if (futureReply.IsSet()) {
            futureReply.GetOrCrash()
                .ThrowOnError();
            // An unused stream stays open after a successful RPC reply.
            if (lastCallId == 0 && !futureCommand.IsSet()) {
                return;
            }
            THROW_ERROR_EXCEPTION_UNLESS(futureCommand.IsSet(), "Batch ended before callback EOF");
        }
        if (readyCallId == 0) {
            auto frame = futureCommand.GetOrCrash()
                .ValueOrThrow();
            if (!frame) {
                THROW_ERROR_EXCEPTION_UNLESS(pending.empty(), "Unfinished batch callbacks");
                return;
            }
            // The batch may have failed while we were reading its last command.
            if (auto responseOrError = futureReply.TryGet()) {
                responseOrError->ThrowOnError();
                THROW_ERROR_EXCEPTION("Callback after batch completion");
            }
            THROW_ERROR_EXCEPTION_IF(frame.Size() > MaxCallbackFrameSize, "Callback command too large");
            TCallbackCommand command;
            THROW_ERROR_EXCEPTION_UNLESS(command.ParseFromArray(frame.Begin(), frame.Size()) && command.call_id(), "Invalid callback command");
            const auto callId = command.call_id();
            if (command.has_cancel()) {
                THROW_ERROR_EXCEPTION_IF(callId > lastCallId, "Unknown callback id");
                // A late cancellation can cross its result in flight.
                if (auto it = pending.find(callId); it != pending.end()) {
                    it->second.Cancel(TError(NYT::EErrorCode::Canceled, "Companion canceled throttling"));
                }
            } else {
                THROW_ERROR_EXCEPTION_UNLESS(command.call().has_throttler() && callId > lastCallId, "Invalid or repeated callback");
                THROW_ERROR_EXCEPTION_IF(pending.size() >= MaxCallbackCount, "Too many active callbacks");
                lastCallId = callId;
                auto futureResponse = ExecuteThrottler(attempt, command.call().throttler());
                subscribe(futureResponse.AsVoid(), callId);
                pending.emplace(callId, std::move(futureResponse));
            }
            futureCommand = commands->Read();
            subscribe(futureCommand.AsVoid(), 0);
        } else {
            auto it = GetIteratorOrCrash(pending, readyCallId);
            TCallbackResult result;
            result.set_call_id(readyCallId);
            const auto& responseOrError = it->second.GetOrCrash();
            if (responseOrError.IsOK()) {
                *result.mutable_throttler() = responseOrError.Value();
            } else {
                NYT::ToProto(result.mutable_error(), responseOrError);
            }
            THROW_ERROR_EXCEPTION_IF(result.ByteSizeLong() > MaxCallbackFrameSize, "Callback result too large");
            WaitForFast(results->Write(SerializeProtoToRef(result)))
                .ThrowOnError();
            pending.erase(it);
        }
    }
}

} // namespace

TCompanionProxy::TReqProcessBatchPtr CreateCallbackBatchRetry(
    const TCompanionProxy& proxy,
    const TCompanionProxy::TReqProcessBatch& previous)
{
    // A timeout may precede serialization on the bus. Leave the old body and
    // attachments intact and share the payload buffers with the new RPC.
    auto request = proxy.ProcessBatchWithCallbacks();
    request->CopyFrom(previous);
    request->Attachments() = previous.Attachments();
    return request;
}

TCompanionProxy::TErrorOrRspProcessBatchPtr InvokeBatchWithCallbacks(
    const TCompanionProxy::TReqProcessBatchPtr& request,
    const TCompanionThrottlerAttempt& attempt)
{
    // Every command read races the RPC reply. An unused stream never gets EOF,
    // so a separate read timer would survive the batch until its deadline.
    request->ClientAttachmentsStreamingParameters().WriteTimeout = request->GetTimeout();
    request->ServerAttachmentsStreamingParameters().ReadTimeout = request->GetTimeout();
    request->ServerAttachmentsStreamingParameters().WriteTimeout = request->GetTimeout();
    auto futureReply = request->Invoke();
    attempt.Cancellation->PropagateTo(futureReply);
    auto guard = Finally([&] {
        if (!futureReply.IsSet()) {
            futureReply.Cancel(TError(NYT::EErrorCode::Canceled, "Companion callback processing stopped"));
        }
    });
    try {
        ServeCallbacks(request, futureReply, attempt);
        // The final reply terminates the result stream. Closing it separately races the reply.
        return WaitForFast(futureReply);
    } catch (const std::exception& ex) {
        return TError(ex);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
