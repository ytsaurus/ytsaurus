#include "batch_callbacks.h"

#include <yt/yt/flow/library/cpp/companion/client/batch_callbacks.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/service.h>

namespace NYT::NFlow::NCompanionServer {

using namespace NConcurrency;
using namespace NProto::NCompanion;

////////////////////////////////////////////////////////////////////////////////

TBatchCallbacks::TBatchCallbacks(NRpc::IServiceContextPtr context, IInvokerPtr invoker)
    : Context_(std::move(context))
    , Invoker_(std::move(invoker))
{ }

TFuture<TRspExecuteThrottler> TBatchCallbacks::Invoke(const TReqExecuteThrottler& request)
{
    if (request.throttler_id().size() > NCompanion::MaxThrottlerIdSize) {
        return MakeFuture<TResponse>(TError("Throttler id too long"));
    }
    TCallbackCommand command;
    *command.mutable_call()->mutable_throttler() = request;
    auto promise = NewPromise<TResponse>();
    TFuture<void> futureWrite;
    bool startRead;
    {
        auto guard = Guard(Lock_);
        if (!Error_.IsOK()) {
            return MakeFuture<TResponse>(Error_);
        }
        if (Finishing_) {
            return MakeFuture<TResponse>(TError("Batch callbacks finished"));
        }
        if (Pending_.size() >= NCompanion::MaxCallbackCount) {
            return MakeFuture<TResponse>(TError("Too many active callbacks"));
        }
        const auto callId = ++LastCallId_;
        command.set_call_id(callId);
        promise.OnCanceled(BIND_NO_PROPAGATE(&TBatchCallbacks::Cancel, MakeWeak(this), callId));
        // YT RPC creates the streams on first use. Enqueue commands in call id order.
        futureWrite = Context_->GetResponseAttachmentsStream()->Write(SerializeProtoToRef(command));
        startRead = Pending_.empty();
        Pending_.emplace(callId, promise);
    }
    WatchWrite(futureWrite);
    if (startRead) {
        ReadResult();
    }
    return promise.ToFuture();
}

void TBatchCallbacks::WatchWrite(const TFuture<void>& futureWrite)
{
    futureWrite.Subscribe(BIND_NO_PROPAGATE(&TBatchCallbacks::Abort, MakeWeak(this)));
}

void TBatchCallbacks::Cancel(ui64 callId, const TError& /*error*/)
{
    try {
        TCallbackCommand command;
        command.set_call_id(callId);
        command.mutable_cancel();
        auto guard = Guard(Lock_);
        if (!Pending_.contains(callId)) {
            return;
        }
        auto futureWrite = Context_->GetResponseAttachmentsStream()->Write(SerializeProtoToRef(command));
        guard.Release();
        WatchWrite(futureWrite);
    } catch (const std::exception& ex) {
        Abort(TError(ex));
    }
}

void TBatchCallbacks::ReadResult()
{
    // Do not schedule the reader on the serialized job invoker waiting for it.
    Context_->GetRequestAttachmentsStream()->Read().Subscribe(BIND_NO_PROPAGATE(&TBatchCallbacks::OnResult, MakeWeak(this)).Via(Invoker_));
}

void TBatchCallbacks::OnResult(const TErrorOr<TSharedRef>& frameOrError)
{
    try {
        const auto& data = frameOrError.ValueOrThrow();
        THROW_ERROR_EXCEPTION_UNLESS(data && data.Size() <= NCompanion::MaxCallbackFrameSize, "Invalid callback result frame");
        TCallbackResult result;
        const bool validResult = result.ParseFromArray(data.Begin(), data.Size()) && (result.has_throttler() || result.has_error());
        THROW_ERROR_EXCEPTION_UNLESS(validResult, "Invalid callback result");
        THROW_ERROR_EXCEPTION_IF(result.has_error() && result.error().code() == 0, "Callback error has an OK code");
        TErrorOr<TResponse> responseOrError = result.has_error()
            ? TErrorOr<TResponse>(NYT::FromProto<TError>(result.error()))
            : TErrorOr<TResponse>(std::move(*result.mutable_throttler()));

        auto guard = Guard(Lock_);
        auto it = Pending_.find(result.call_id());
        if (it == Pending_.end()) {
            THROW_ERROR_EXCEPTION("Unexpected callback result id %v",
                result.call_id());
        }
        auto promise = std::move(it->second);
        Pending_.erase(it);
        bool readMore = !Pending_.empty();
        guard.Release();
        // A subscriber may synchronously issue another call and wait for it.
        if (readMore) {
            ReadResult();
        }
        promise.TrySet(std::move(responseOrError));
    } catch (const std::exception& ex) {
        Abort(TError(ex));
    }
}

void TBatchCallbacks::Abort(const TError& error)
{
    if (error.IsOK()) {
        return;
    }
    decltype(Pending_) pending;
    {
        auto guard = Guard(Lock_);
        if (!Error_.IsOK()) {
            return;
        }
        Error_ = error;
        pending.swap(Pending_);
    }
    for (const auto& [callId, promise] : pending) {
        promise.TrySet(error);
    }
}

void TBatchCallbacks::Finish()
{
    std::vector<TFuture<void>> pending;
    {
        auto guard = Guard(Lock_);
        Finishing_ = true;
        Error_.ThrowOnError();
        if (!LastCallId_) {
            return;
        }
        for (const auto& [callId, promise] : Pending_) {
            pending.push_back(promise.ToFuture().AsVoid());
        }
    }

    // Cancel abandoned throttles and consume their replies before sending EOF.
    for (const auto& future : pending) {
        future.Cancel(TError(NYT::EErrorCode::Canceled, "Batch finished"));
    }
    WaitFor(AllSet(std::move(pending)))
        .ThrowOnError();
    {
        auto guard = Guard(Lock_);
        Error_.ThrowOnError();
    }
    WaitFor(Context_->GetResponseAttachmentsStream()->Close())
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
