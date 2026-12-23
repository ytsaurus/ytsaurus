#include "channel.h"
#include "config.h"
#include "dispatcher.h"
#include "helpers.h"

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/rpc/channel.h>
#include <yt/yt/core/rpc/channel_detail.h>
#include <yt/yt/core/rpc/message.h>
#include <yt/yt/core/rpc/stream.h>
#include <yt/yt_proto/yt/core/rpc/proto/rpc.pb.h>

#include <yt/yt/core/ytree/fluent.h>

#include <contrib/libs/grpc/include/grpc/grpc.h>
#include <contrib/libs/grpc/src/core/lib/channel/call_tracer.h>
#include <contrib/libs/grpc/src/core/lib/surface/call.h>

#include <library/cpp/yt/system/rw_spin_lock.h>
#include <library/cpp/yt/system/spin_lock.h>

#include <library/cpp/yt/memory/leaky_ref_counted_singleton.h>

#include <array>

namespace NYT::NRpc::NGrpc {
namespace {

using namespace NRpc;
using namespace NYTree;
using namespace NYson;
using namespace NConcurrency;
using namespace NBus;

using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

class TGrpcCallTracer final
    : public grpc_core::ClientCallTracer::CallAttemptTracer
{
public:
    void RecordAnnotation(y_absl::string_view /*annotation*/) override
    { }

    // TODO(babenko): migrate to std::string
    TString TraceId() override
    {
        return {};
    }

    // TODO(babenko): migrate to std::string
    TString SpanId() override
    {
        return {};
    }

    bool IsSampled() override
    {
        return false;
    }

    void RecordSendInitialMetadata(
        grpc_metadata_batch* /*send_initial_metadata*/) override
    { }

    void RecordSendTrailingMetadata(grpc_metadata_batch* /*send_trailing_metadata*/) override
    { }

    void RecordSendMessage(const grpc_core::SliceBuffer& /*send_message*/) override
    { }

    void RecordReceivedInitialMetadata(grpc_metadata_batch* /*recv_initial_metadata*/) override
    { }

    void RecordSendCompressedMessage(const grpc_core::SliceBuffer& /*send_compressed_message*/) override
    { }

    void RecordReceivedMessage(const grpc_core::SliceBuffer& /*recv_message*/) override
    { }

    void RecordReceivedDecompressedMessage(const grpc_core::SliceBuffer& /*recv_decompressed_message*/) override
    { }

    void RecordCancel(grpc_error_handle cancelError) override
    {
        auto current = Error_.get();
        Error_.set(cancelError);
    }

    TError GetError()
    {
        auto error = Error_.get();
        intptr_t statusCode;
        if (!grpc_error_get_int(error, grpc_core::StatusIntProperty::kRpcStatus, &statusCode)) {
            statusCode = GRPC_STATUS_UNKNOWN;
        }
        // TODO(babenko): migrate to std::string
        TString statusDetail;
        if (!grpc_error_get_str(error, grpc_core::StatusStrProperty::kDescription, &statusDetail)) {
            statusDetail = "Unknown error";
        }

        return TError(StatusCodeToErrorCode(static_cast<grpc_status_code>(statusCode)), std::move(statusDetail), TError::DisableFormat)
            .With("status_code", statusCode);
    }

    void RecordReceivedTrailingMetadata(
        y_absl::Status /*status*/,
        grpc_metadata_batch* /*recv_trailing_metadata*/,
        const grpc_transport_stream_stats* /*transport_stream_stats*/) override
    { }

    void RecordEnd(const gpr_timespec& /*latency*/) override
    { }

    void RecordAnnotation(const Annotation& /*annotation*/) override
    { }

    std::shared_ptr<grpc_core::TcpTracerInterface> StartNewTcpTrace() override
    { return {}; }

    void SetOptionalLabel(
        OptionalLabelKey /*key*/,
        grpc_core::RefCountedStringValue /*value*/) override
    { }

private:
    AtomicError Error_;
};

DECLARE_REFCOUNTED_TYPE(TGrpcCallTracer)
DEFINE_REFCOUNTED_TYPE(TGrpcCallTracer)

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TChannel)

DEFINE_ENUM(EClientCallStage,
    (SendingRequest)
    (ReceivingInitialMetadata)
    (ReceivingResponse)
    (ReceivingStreamingMessage)
    (ReceivingStreamingStatus)
);

class TChannel
    : public NRpc::NGrpc::IGrpcChannel
{
public:
    explicit TChannel(TChannelConfigPtr config)
        : Config_(std::move(config))
        , EndpointAddress_(Config_->Address)
        , EndpointAttributes_(ConvertToAttributes(BuildYsonStringFluently()
            .BeginMap()
                .Item("address").Value(EndpointAddress_)
            .EndMap()))
        , Credentials_(
            Config_->Credentials ?
                LoadChannelCredentials(Config_->Credentials) :
                TGrpcChannelCredentialsPtr(grpc_insecure_credentials_create()))
    {
        TGrpcChannelArgs args(Config_->GrpcArguments);
        Channel_ = TGrpcChannelPtr(grpc_channel_create(
            Config_->Address.c_str(),
            Credentials_.Unwrap(),
            args.Unwrap()));
    }

    // IChannel implementation.
    const std::string& GetEndpointDescription() const override
    {
        return EndpointAddress_;
    }

    const IAttributeDictionary& GetEndpointAttributes() const override
    {
        return *EndpointAttributes_;
    }

    IClientRequestControlPtr Send(
        IClientRequestPtr request,
        IClientResponseHandlerPtr responseHandler,
        const TSendOptions& options) override
    {
        auto guard = ReaderGuard(SpinLock_);
        if (!TerminationError_.IsOK()) {
            auto error = TerminationError_;
            guard.Release();
            responseHandler->HandleError(std::move(error), EndpointAddress_);
            return nullptr;
        }
        // The handler uses the request only during setup to avoid a reference cycle:
        // request -> attachment streams -> abort callbacks -> handler -> request.
        auto callHandler = New<TCallHandler>(
            this,
            options,
            request,
            std::move(responseHandler));
        callHandler->Initialize(request);
        return callHandler;
    }

    void Terminate(const TError& error) override
    {
        {
            auto guard = WriterGuard(SpinLock_);

            if (!TerminationError_.IsOK()) {
                return;
            }

            TerminationError_ = error;
            LibraryLock_.Reset();
            Channel_.Reset();
        }

        Terminated_.Fire(TerminationError_);
    }

    void SubscribeTerminated(const TCallback<void(const TError&)>& callback) override
    {
        Terminated_.Subscribe(callback);
    }

    void UnsubscribeTerminated(const TCallback<void(const TError&)>& callback) override
    {
        Terminated_.Unsubscribe(callback);
    }

    // Custom methods.
    const std::string& GetEndpointAddress() const
    {
        return EndpointAddress_;
    }

    int GetInflightRequestCount() override
    {
        return ConcurrentCallCount_.load(std::memory_order::relaxed);
    }

    const IMemoryUsageTrackerPtr& GetChannelMemoryTracker() override
    {
        return MemoryUsageTracker_;
    }

    grpc_connectivity_state CheckConnectivityState(bool tryToConnect) override
    {
        return grpc_channel_check_connectivity_state(Channel_.Unwrap(), tryToConnect);
    }

private:
    const TChannelConfigPtr Config_;
    const std::string EndpointAddress_;
    const IAttributeDictionaryPtr EndpointAttributes_;
    const IMemoryUsageTrackerPtr MemoryUsageTracker_ = GetNullMemoryUsageTracker();

    TSingleShotCallbackList<void(const TError&)> Terminated_;

    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, SpinLock_);
    TError TerminationError_;
    TGrpcLibraryLockPtr LibraryLock_ = TDispatcher::Get()->GetLibraryLock();
    TGrpcChannelPtr Channel_;
    TGrpcChannelCredentialsPtr Credentials_;
    std::atomic<int> ConcurrentCallCount_;


    class TCallHandler
        : public TCompletionQueueTag
        , public TClientRequestPerformanceProfiler
    {
    public:
        TCallHandler(
            TChannelPtr owner,
            const TSendOptions& options,
            const IClientRequestPtr& request,
            IClientResponseHandlerPtr responseHandler)
            : TClientRequestPerformanceProfiler(request->GetService(), request->GetMethod())
            , Owner_(std::move(owner))
            , Options_(options)
            , RequestId_(request->GetRequestId())
            , RealmId_(request->GetRealmId())
            , Service_(request->GetService())
            , Method_(request->GetMethod())
            , StreamingEnabled_(request->IsStreamingEnabled())
            , StreamingWindowSize_(request->ServerAttachmentsStreamingParameters().WindowSize)
            , ResponseHandler_(std::move(responseHandler))
            , GuardedCompletionQueue_(TDispatcher::Get()->PickRandomGuardedCompletionQueue())
        {
            Owner_->ConcurrentCallCount_.fetch_add(1, std::memory_order::relaxed);
        }

        ~TCallHandler()
        {
            Owner_->ConcurrentCallCount_.fetch_sub(1, std::memory_order::relaxed);
        }

        void Initialize(const IClientRequestPtr& request)
        {
            request->Header().set_start_time(ToProto(TInstant::Now()));

            YT_TLOG_DEBUG("Sending request")
                .With("RequestId", request->GetRequestId())
                .WithFormat("Method", "%v.%v", request->GetService(), request->GetMethod())
                .With("Timeout", Options_.Timeout);

            {
                auto completionQueueGuard = GuardedCompletionQueue_->TryLock();
                if (!completionQueueGuard) {
                    NotifyError(
                        YT_TLOG_STATIC_ANCHOR_REF(),
                        "Failed to initialize request call"_sb,
                        TError("Completion queue is shut down"));
                    return;
                }

                auto methodSlice = BuildGrpcMethodString();
                Call_ = TGrpcCallPtr(grpc_channel_create_call(
                    Owner_->Channel_.Unwrap(),
                    /*parent_call*/ nullptr,
                    /*propagation_mask*/ 0,
                    completionQueueGuard->Unwrap(),
                    methodSlice,
                    /*host*/ nullptr,
                    GetDeadline(),
                    /*reserved*/ nullptr));
                grpc_slice_unref(methodSlice);

                Tracer_ = New<TGrpcCallTracer>();
                grpc_call_context_set(Call_.Unwrap(), GRPC_CONTEXT_CALL_TRACER, Tracer_.Get(), [] (void* ptr) {
                    NYT::Unref(static_cast<TGrpcCallTracer*>(ptr));
                });
                NYT::Ref(Tracer_.Get());
            }
            InitialMetadataBuilder_.Add(RequestIdMetadataKey, ToString(request->GetRequestId()));
            InitialMetadataBuilder_.Add(StartTimeMetadataKey, ToString(request->Header().start_time()));
            if (request->GetUser() != RootUserName) {
                InitialMetadataBuilder_.Add(UserMetadataKey, request->GetUser());
            }
            if (!request->GetUserTag().empty()) {
                InitialMetadataBuilder_.Add(UserTagMetadataKey, request->GetUserTag());
            }

            TProtocolVersion protocolVersion{
                request->Header().protocol_version_major(),
                request->Header().protocol_version_minor()
            };

            InitialMetadataBuilder_.Add(ProtocolVersionMetadataKey, ToString(protocolVersion));

            if (request->Header().HasExtension(NRpc::NProto::TCredentialsExt::credentials_ext)) {
                const auto& credentialsExt = request->Header().GetExtension(NRpc::NProto::TCredentialsExt::credentials_ext);
                if (credentialsExt.has_token()) {
                    InitialMetadataBuilder_.Add(AuthTokenMetadataKey, credentialsExt.token());
                }
                if (credentialsExt.has_session_id()) {
                    InitialMetadataBuilder_.Add(AuthSessionIdMetadataKey, credentialsExt.session_id());
                }
                if (credentialsExt.has_ssl_session_id()) {
                    InitialMetadataBuilder_.Add(AuthSslSessionIdMetadataKey, credentialsExt.ssl_session_id());
                }
                if (credentialsExt.has_user_ticket()) {
                    InitialMetadataBuilder_.Add(AuthUserTicketMetadataKey, credentialsExt.user_ticket());
                }
                if (credentialsExt.has_service_ticket()) {
                    InitialMetadataBuilder_.Add(AuthServiceTicketMetadataKey, credentialsExt.service_ticket());
                }
            }

            if (const auto* traceContext = NTracing::TryGetCurrentTraceContext()) {
                InitialMetadataBuilder_.Add(TracingTraceIdMetadataKey, ToString(traceContext->GetTraceId()));
                InitialMetadataBuilder_.Add(TracingSpanIdMetadataKey, ToString(traceContext->GetSpanId()));
                if (traceContext->IsSampled()) {
                    InitialMetadataBuilder_.Add(TracingSampledMetadataKey, "1");
                }
                if (traceContext->IsDebug()) {
                    InitialMetadataBuilder_.Add(TracingDebugMetadataKey, "1");
                }
            }

            if (request->Header().HasExtension(NRpc::NProto::TCustomMetadataExt::custom_metadata_ext)) {
                const auto& customMetadataExt = request->Header().GetExtension(NRpc::NProto::TCustomMetadataExt::custom_metadata_ext);
                for (const auto& [key, value] : customMetadataExt.entries()) {
                    InitialMetadataBuilder_.Add(key.c_str(), value);
                }
            }

            try {
                THROW_ERROR_EXCEPTION_IF(
                    request->IsAttachmentCompressionEnabled(),
                    "Compression codecs are not supported in RPC over GRPC");
                RequestBody_ = request->Serialize();
            } catch (const std::exception& ex) {
                auto responseHandler = TryAcquireResponseHandler();
                YT_VERIFY(responseHandler);
                responseHandler->HandleError(TError(NRpc::EErrorCode::TransportError, "Request serialization failed")
                    .With(ex));
                return;
            }

            if (request->Header().has_request_codec()) {
                InitialMetadataBuilder_.Add(RequestCodecKey, ToString(request->Header().request_codec()));
            }
            if (request->Header().has_response_codec()) {
                ResponseCodec_ = request->Header().response_codec();
                InitialMetadataBuilder_.Add(ResponseCodecKey, ToString(*ResponseCodec_));
            }

            YT_VERIFY(RequestBody_.Size() >= 2);
            TMessageWithAttachments messageWithAttachments;
            if (request->IsLegacyRpcCodecsEnabled()) {
                messageWithAttachments.Message = ExtractMessageFromEnvelopedMessage(RequestBody_[1]);
            } else {
                messageWithAttachments.Message = RequestBody_[1];
            }

            for (int index = 2; index < std::ssize(RequestBody_); ++index) {
                messageWithAttachments.Attachments.push_back(RequestBody_[index]);
            }

            RequestBodyBuffer_ = MessageWithAttachmentsToByteBuffer(messageWithAttachments);
            if (!messageWithAttachments.Attachments.empty()) {
                InitialMetadataBuilder_.Add(MessageBodySizeMetadataKey, ToString(messageWithAttachments.Message.Size()));
            }

            std::array<grpc_op, 3> ops;

            ops[0].op = GRPC_OP_SEND_INITIAL_METADATA;
            ops[0].flags = 0;
            ops[0].reserved = nullptr;
            ops[0].data.send_initial_metadata.maybe_compression_level.is_set = false;
            ops[0].data.send_initial_metadata.metadata = InitialMetadataBuilder_.Unwrap();
            ops[0].data.send_initial_metadata.count = InitialMetadataBuilder_.GetSize();

            ops[1].op = GRPC_OP_SEND_MESSAGE;
            ops[1].data.send_message.send_message = RequestBodyBuffer_.Unwrap();
            ops[1].flags = 0;
            ops[1].reserved = nullptr;

            ops[2].op = GRPC_OP_SEND_CLOSE_FROM_CLIENT;
            ops[2].flags = 0;
            ops[2].reserved = nullptr;

            TryStartBatch(ops, EClientCallStage::SendingRequest);
        }

        // TCompletionQueueTag overrides
        void Run(bool success, int cookie) override
        {
            // Release this batch's reference from TryStartBatch after its callback finishes.
            auto finally = Finally([this] { Unref(); });
            const auto guard = TraceContext_.MakeTraceContextGuard();

            auto error = success ? TError() : Tracer_->GetError();

            switch (static_cast<EClientCallStage>(cookie)) {
                case EClientCallStage::SendingRequest:
                    OnRequestSent(error);
                    break;

                case EClientCallStage::ReceivingInitialMetadata:
                    OnInitialMetadataReceived(error);
                    break;

                case EClientCallStage::ReceivingResponse:
                    OnResponseReceived(error);
                    break;

                case EClientCallStage::ReceivingStreamingMessage:
                    OnStreamingMessageReceived(success);
                    break;

                case EClientCallStage::ReceivingStreamingStatus:
                    OnStreamingStatusReceived(error);
                    break;

                default:
                    YT_ABORT();
            }
        }

        // IClientRequestControl overrides
        void Cancel() override
        {
            auto result = grpc_call_cancel(Call_.Unwrap(), nullptr);
            YT_VERIFY(result == GRPC_CALL_OK);

            YT_TLOG_DEBUG("Request canceled")
                .With("RequestId", RequestId_);

            NotifyError(
                YT_TLOG_STATIC_ANCHOR_REF(),
                "Request canceled"_sb,
                TError(NYT::EErrorCode::Canceled, "Request canceled"));
        }

        TFuture<void> SendStreamingPayload(const TStreamingPayload& payload) override
        {
            // The unary request was already half-closed by Initialize. Allow the
            // input stream adapter to close its request stream, but reject data.
            if (payload.Attachments.size() != 1 || payload.Attachments.front()) {
                return MakeFuture(TError(NRpc::EErrorCode::StreamingNotSupported,
                    "Client streaming is not supported in RPC over GRPC"));
            }
            if (auto handler = GetResponseHandler()) {
                handler->HandleStreamingFeedback({.ReadPosition = 1});
            }
            return OKFuture;
        }

        TFuture<void> SendStreamingFeedback(const TStreamingFeedback& feedback) override
        {
            {
                auto guard = Guard(StreamingLock_);
                StreamingReadPosition_ = std::max(StreamingReadPosition_, feedback.ReadPosition);
            }
            TryReceiveStreamingMessage();
            return OKFuture;
        }

    private:
        const TChannelPtr Owner_;
        const TSendOptions Options_;
        // Streaming abort callbacks retain this control, so retaining the
        // request (which owns those streams) would create a reference cycle.
        const TRequestId RequestId_;
        const TRealmId RealmId_;
        const std::string Service_;
        const std::string Method_;
        const bool StreamingEnabled_;
        const ssize_t StreamingWindowSize_;
        std::optional<int> ResponseCodec_;

        const NLogging::TLogger& Logger = GrpcLogger();

        YT_DECLARE_SPIN_LOCK(TSpinLock, ResponseHandlerLock_);
        IClientResponseHandlerPtr ResponseHandler_;

        // Completion queue must be accessed under read lock
        // in order to prohibit creating new requests after shutting completion queue down.
        TGuardedGrpcCompletionQueue* GuardedCompletionQueue_;
        NYT::NTracing::TTraceContextHandler TraceContext_;
        TGrpcCallPtr Call_;
        TGrpcCallTracerPtr Tracer_;
        TSharedRefArray RequestBody_;
        TGrpcByteBufferPtr RequestBodyBuffer_;
        TGrpcMetadataArray ResponseInitialMetadata_;
        TGrpcByteBufferPtr ResponseBodyBuffer_;
        TGrpcMetadataArray ResponseFinalMetadata_;
        grpc_status_code ResponseStatusCode_ = GRPC_STATUS_UNKNOWN;
        TGrpcSlice ResponseStatusDetails_;

        YT_DECLARE_SPIN_LOCK(TSpinLock, StreamingLock_);
        ssize_t StreamingReadPosition_ = 0;
        ssize_t StreamingReceivedPosition_ = 0;
        int StreamingSequenceNumber_ = 0;
        bool StreamingReadInFlight_ = false;
        bool StreamingEof_ = false;
        bool StreamingStatusReceived_ = false;
        bool StreamingFinished_ = false;

        TGrpcMetadataArrayBuilder InitialMetadataBuilder_;


        IClientResponseHandlerPtr GetResponseHandler()
        {
            auto guard = Guard(ResponseHandlerLock_);
            return ResponseHandler_;
        }

        IClientResponseHandlerPtr TryAcquireResponseHandler()
        {
            IClientResponseHandlerPtr result;

            auto guard = Guard(ResponseHandlerLock_);

            // NB! Reset response handler explicitly.
            // Implicit destruction in ~TCallHandler is impossible
            // because of the following cycle dependency:
            // futureState -> TCallHandler -> responseHandler -> futureState.
            result.Swap(ResponseHandler_);

            return result;
        }

        //! Builds /<service>/<method> string.
        grpc_slice BuildGrpcMethodString()
        {
            auto length =
                1 + // slash
                Service_.length() +
                1 + // slash
                Method_.length();
            auto slice = grpc_slice_malloc(length);
            auto* ptr = GRPC_SLICE_START_PTR(slice);
            *ptr++ = '/';
            ::memcpy(ptr, Service_.c_str(), Service_.length());
            ptr += Service_.length();
            *ptr++ = '/';
            ::memcpy(ptr, Method_.c_str(), Method_.length());
            ptr += Method_.length();
            YT_ASSERT(ptr == GRPC_SLICE_END_PTR(slice));
            return slice;
        }

        gpr_timespec GetDeadline() const
        {
            return Options_.Timeout
                ? gpr_time_add(
                    gpr_now(GPR_CLOCK_REALTIME),
                    gpr_time_from_micros(Options_.Timeout->MicroSeconds(), GPR_TIMESPAN))
                : gpr_inf_future(GPR_CLOCK_REALTIME);
        }

        void OnRequestSent(const TError& error)
        {
            if (!error.IsOK()) {
                NotifyError(
                    YT_TLOG_STATIC_ANCHOR_REF(),
                    "Failed to send request"_sb,
                    error);
                return;
            }

            YT_TLOG_DEBUG("Request sent")
                .With("RequestId", RequestId_)
                .WithFormat("Method", "%v.%v", Service_, Method_);

            ProfileRequest(RequestBody_);

            std::array<grpc_op, 1> ops;

            ops[0].op = GRPC_OP_RECV_INITIAL_METADATA;
            ops[0].flags = 0;
            ops[0].reserved = nullptr;
            ops[0].data.recv_initial_metadata.recv_initial_metadata = ResponseInitialMetadata_.Unwrap();

            TryStartBatch(ops, EClientCallStage::ReceivingInitialMetadata);
        }

        void OnInitialMetadataReceived(const TError& error)
        {
            if (!error.IsOK()) {
                NotifyError(
                    YT_TLOG_STATIC_ANCHOR_REF(),
                    "Failed to receive initial response metadata"_sb,
                    error);
                return;
            }

            ProfileAcknowledgement();
            YT_TLOG_DEBUG("Initial response metadata received")
                .With("RequestId", RequestId_);

            if (StreamingEnabled_) {
                std::array<grpc_op, 1> ops;
                FillReceiveStatusOp(&ops[0]);
                if (TryStartBatch(ops, EClientCallStage::ReceivingStreamingStatus)) {
                    TryReceiveStreamingMessage();
                }
                return;
            }

            std::array<grpc_op, 2> ops;

            ops[0].op = GRPC_OP_RECV_MESSAGE;
            ops[0].flags = 0;
            ops[0].reserved = nullptr;
            ops[0].data.recv_message.recv_message = ResponseBodyBuffer_.GetPtr();

            FillReceiveStatusOp(&ops[1]);
            TryStartBatch(ops, EClientCallStage::ReceivingResponse);
        }

        void FillReceiveStatusOp(grpc_op* op)
        {
            op->op = GRPC_OP_RECV_STATUS_ON_CLIENT;
            op->flags = 0;
            op->reserved = nullptr;
            op->data.recv_status_on_client.trailing_metadata = ResponseFinalMetadata_.Unwrap();
            op->data.recv_status_on_client.status = &ResponseStatusCode_;
            op->data.recv_status_on_client.status_details = ResponseStatusDetails_.Unwrap();
            op->data.recv_status_on_client.error_string = nullptr;
        }

        TError GetResponseStatusError()
        {
            if (ResponseStatusCode_ == GRPC_STATUS_OK) {
                return {};
            }
            if (auto serializedError = ResponseFinalMetadata_.Find(ErrorMetadataKey)) {
                return DeserializeError(*serializedError);
            }
            return TError(StatusCodeToErrorCode(ResponseStatusCode_), ResponseStatusDetails_.AsString(), TError::DisableFormat)
                .With("status_code", ResponseStatusCode_);
        }

        void TryReceiveStreamingMessage()
        {
            {
                auto guard = Guard(StreamingLock_);
                if (StreamingFinished_ || StreamingEof_ || StreamingReadInFlight_ ||
                    StreamingReceivedPosition_ - StreamingReadPosition_ >=
                        std::max<ssize_t>(1, StreamingWindowSize_))
                {
                    return;
                }
                StreamingReadInFlight_ = true;
            }

            std::array<grpc_op, 1> ops;
            ops[0].op = GRPC_OP_RECV_MESSAGE;
            ops[0].flags = 0;
            ops[0].reserved = nullptr;
            ops[0].data.recv_message.recv_message = ResponseBodyBuffer_.GetPtr();
            TryStartBatch(ops, EClientCallStage::ReceivingStreamingMessage);
        }

        void OnStreamingMessageReceived(bool success)
        {
            if (!success || !ResponseBodyBuffer_) {
                {
                    auto guard = Guard(StreamingLock_);
                    StreamingReadInFlight_ = false;
                    StreamingEof_ = true;
                }
                MaybeFinishStreamingResponse();
                return;
            }

            TSharedRef message;
            try {
                message = ByteBufferToMessageWithAttachments(
                    ResponseBodyBuffer_.Unwrap(),
                    /*messageBodySize*/ std::nullopt,
                    /*enveloped*/ false).Message;
            } catch (const std::exception& ex) {
                NotifyError(
                    YT_TLOG_STATIC_ANCHOR_REF(),
                    "Failed to receive streaming response message"_sb,
                    TError(NRpc::EErrorCode::TransportError, "Failed to receive streaming response message").With(ex));
                return;
            }
            ResponseBodyBuffer_.Reset();

            TStreamingPayload payload{
                .Codec = NCompression::ECodec::None,
                .Attachments = {message},
            };
            {
                auto guard = Guard(StreamingLock_);
                if (StreamingFinished_) {
                    return;
                }
                payload.SequenceNumber = StreamingSequenceNumber_++;
                StreamingReceivedPosition_ += GetStreamingAttachmentSize(message);
            }
            if (auto handler = GetResponseHandler()) {
                handler->HandleStreamingPayload(payload);
            }

            {
                auto guard = Guard(StreamingLock_);
                StreamingReadInFlight_ = false;
            }
            TryReceiveStreamingMessage();
        }

        void OnStreamingStatusReceived(const TError& error)
        {
            auto statusError = error.IsOK() ? GetResponseStatusError() : error;
            if (!statusError.IsOK()) {
                NotifyError(
                    YT_TLOG_STATIC_ANCHOR_REF(),
                    "Streaming request failed"_sb,
                    statusError);
                return;
            }
            {
                auto guard = Guard(StreamingLock_);
                StreamingStatusReceived_ = true;
            }
            MaybeFinishStreamingResponse();
        }

        void MaybeFinishStreamingResponse()
        {
            TStreamingPayload payload{
                .Codec = NCompression::ECodec::None,
                .Attachments = {TSharedRef()},
            };
            {
                auto guard = Guard(StreamingLock_);
                if (StreamingFinished_ || !StreamingEof_ || !StreamingStatusReceived_) {
                    return;
                }
                StreamingFinished_ = true;
                payload.SequenceNumber = StreamingSequenceNumber_++;
            }
            if (auto handler = GetResponseHandler()) {
                handler->HandleStreamingPayload(payload);
            }

            // The response body is only a completion marker; all protobuf
            // messages, including empty ones, were delivered through the stream.
            NRpc::NProto::TResponseHeader responseHeader;
            ToProto(responseHeader.mutable_request_id(), RequestId_);
            ToProto(responseHeader.mutable_service(), Service_);
            ToProto(responseHeader.mutable_method(), Method_);
            responseHeader.set_codec(static_cast<int>(NCompression::ECodec::None));
            auto responseMessage = CreateResponseMessage(responseHeader, TSharedRef::MakeEmpty(), {});
            ProfileReply(responseMessage);
            NotifyResponse(std::move(responseMessage));
        }

        void OnResponseReceived(const TError& error)
        {
            if (!error.IsOK()) {
                NotifyError(
                    YT_TLOG_STATIC_ANCHOR_REF(),
                    "Failed to receive response"_sb,
                    error);
                return;
            }

            if (auto statusError = GetResponseStatusError(); !statusError.IsOK()) {
                NotifyError(
                    YT_TLOG_STATIC_ANCHOR_REF(),
                    "Request failed"_sb,
                    statusError);
                return;
            }

            if (!ResponseBodyBuffer_) {
                auto error = TError(NRpc::EErrorCode::ProtocolError, "Empty response body");
                NotifyError(
                    YT_TLOG_STATIC_ANCHOR_REF(),
                    "Request failed"_sb,
                    error);
                return;
            }

            std::optional<ui32> messageBodySize;

            auto messageBodySizeString = ResponseFinalMetadata_.Find(MessageBodySizeMetadataKey);
            if (messageBodySizeString) {
                try {
                    messageBodySize = FromString<ui32>(*messageBodySizeString);
                } catch (const std::exception& ex) {
                    auto error = TError(NRpc::EErrorCode::TransportError, "Failed to parse response message body size")
                        .With(ex);
                    NotifyError(
                        YT_TLOG_STATIC_ANCHOR_REF(),
                        "Failed to parse response message body size"_sb,
                        error);
                    return;
                }
            }

            NRpc::NProto::TResponseHeader responseHeader;
            ToProto(responseHeader.mutable_request_id(), RequestId_);
            ToProto(responseHeader.mutable_service(), Service_);
            ToProto(responseHeader.mutable_method(), Method_);
            if (ResponseCodec_) {
                responseHeader.set_codec(*ResponseCodec_);
            }

            TMessageWithAttachments messageWithAttachments;
            try {
                messageWithAttachments = ByteBufferToMessageWithAttachments(
                    ResponseBodyBuffer_.Unwrap(),
                    messageBodySize,
                    !responseHeader.has_codec());
            } catch (const std::exception& ex) {
                auto error = TError(NRpc::EErrorCode::TransportError, "Failed to receive request body").With(ex);
                NotifyError(
                    YT_TLOG_STATIC_ANCHOR_REF(),
                    "Failed to receive request body"_sb,
                    error);
                return;
            }

            auto responseMessage = CreateResponseMessage(
                responseHeader,
                messageWithAttachments.Message,
                messageWithAttachments.Attachments);

            ProfileReply(responseMessage);
            NotifyResponse(std::move(responseMessage));
        }

        template <class TOps>
        bool TryStartBatch(const TOps& ops, EClientCallStage stage)
        {

            auto completionQueueGuard = GuardedCompletionQueue_->TryLock();
            if (!completionQueueGuard) {
                NotifyError(
                    YT_TLOG_STATIC_ANCHOR_REF(),
                    "Failed to enqueue request operations batch"_sb,
                    TError("Completion queue is shut down"));
                return false;
            }

            // gRPC stores a raw completion tag. Hold one reference per pending batch:
            // streaming message/status receives can overlap and outlive cancellation.
            // Run releases this reference after processing the completion.
            Ref();
            auto result = grpc_call_start_batch(
                Call_.Unwrap(),
                ops.data(),
                ops.size(),
                GetTag(static_cast<int>(stage)),
                nullptr);
            YT_VERIFY(result == GRPC_CALL_OK);
            return true;
        }

        void NotifyError(
            NLogging::NDetail::TStaticAnchorRef anchorRef,
            TStringBuf reason,
            const TError& error)
        {
            auto responseHandler = TryAcquireResponseHandler();
            if (!responseHandler) {
                return;
            }

            if (StreamingEnabled_) {
                {
                    auto guard = Guard(StreamingLock_);
                    StreamingFinished_ = true;
                }
                if (Call_) {
                    grpc_call_cancel(Call_.Unwrap(), nullptr);
                }
            }

            auto detailedError = error
                .With("realm_id", RealmId_)
                .With("service", Service_)
                .With("method", Method_)
                .With("request_id", RequestId_)
                .With(Owner_->GetEndpointAttributes());
            if (Options_.Timeout) {
                detailedError = detailedError
                    .With("timeout", Options_.Timeout);
            }

            ProfileError(error);
            YT_TLOG_EVENT_WITH_STATIC_ANCHOR(
                Logger,
                NLogging::ELogLevel::Debug,
                anchorRef,
                reason)
                .With("RequestId", RequestId_)
                .With(detailedError);

            responseHandler->HandleError(std::move(detailedError), Owner_->GetEndpointAddress());
        }

        void NotifyResponse(TSharedRefArray message)
        {
            auto responseHandler = TryAcquireResponseHandler();
            if (!responseHandler) {
                return;
            }

            auto elapsed = ProfileComplete();
            YT_TLOG_DEBUG("Response received")
                .With("RequestId", RequestId_)
                .WithFormat("Method", "%v.%v", Service_, Method_)
                .With("TotalTime", elapsed);

            responseHandler->HandleResponse(
                std::move(message),
                /*address*/ Owner_->GetEndpointAddress());
        }
    };
};

DEFINE_REFCOUNTED_TYPE(TChannel)

////////////////////////////////////////////////////////////////////////////////

class TChannelFactory
    : public IChannelFactory
{
public:
    explicit TChannelFactory(TChannelFactoryConfigPtr config)
        : FactoryConfig_(std::move(config))
    { }

    IChannelPtr CreateChannel(const std::string& address) override
    {
        auto channelConfig = New<TChannelConfig>();
        channelConfig->Load(ConvertToNode(FactoryConfig_), /*postprocess*/ false, /*setDefaults*/ false);
        channelConfig->Address = address;
        channelConfig->Postprocess();
        return CreateGrpcChannel(channelConfig);
    }

private:
    const TChannelFactoryConfigPtr FactoryConfig_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

IGrpcChannelPtr CreateGrpcChannel(TChannelConfigPtr config)
{
    return New<TChannel>(std::move(config));
}

IChannelFactoryPtr CreateGrpcChannelFactory(TChannelFactoryConfigPtr config)
{
    return New<TChannelFactory>(std::move(config));
}

IChannelFactoryPtr GetDefaultGrpcChannelFactory()
{
    return LeakyRefCountedSingleton<TChannelFactory>(New<TChannelFactoryConfig>());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NRpc::NGrpc
