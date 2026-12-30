#include "rpc.h"

#include <yt/yt/core/actions/future.h>

#include <utility>

namespace NYT::NFlow::NPythonCompanion {

using namespace NCompanion;

////////////////////////////////////////////////////////////////////////////////

namespace {

void RestorePayload(
    TProtobufString* payload,
    const NProto::NCompanion::TAttachmentSlice& slice,
    const std::vector<TSharedRef>& attachments)
{
    THROW_ERROR_EXCEPTION_UNLESS(payload->empty(), "Both inline and attached companion payloads are present");
    auto ref = GetBatchAttachment(attachments, slice);
    payload->assign(ref.Begin(), ref.Size());
}

void RestoreStates(auto* states, const std::vector<TSharedRef>& attachments)
{
    for (auto& state : *states) {
        for (auto& item : *state.mutable_stateitems()) {
            if (item.has_state_attachment()) {
                THROW_ERROR_EXCEPTION_IF(item.reset() || item.has_state(), "Invalid attached companion state value");
                RestorePayload(item.mutable_state(), item.state_attachment(), attachments);
                item.clear_state_attachment();
            }
        }
    }
}

void PackStates(auto* states, TBatchAttachmentBuilder* builder)
{
    for (auto& state : *states) {
        for (auto& item : *state.mutable_stateitems()) {
            THROW_ERROR_EXCEPTION_IF(item.has_state_attachment(), "Unexpected attachment reference in inline state");
            if (!item.reset()) {
                builder->AddEncoded(item.mutable_state_attachment(), std::move(*item.mutable_state()));
                item.clear_state();
            }
        }
    }
}

void PackRequest(NProto::NCompanion::TReqProcessBatch* request, std::vector<TSharedRef>* attachments)
{
    TBatchAttachmentBuilder builder(attachments);
    for (auto& message : *request->mutable_messages()) {
        THROW_ERROR_EXCEPTION_IF(message.has_payload_attachment(), "Unexpected attachment reference in inline message");
        builder.AddEncoded(message.mutable_payload_attachment(), std::exchange(*message.mutable_message()->mutable_payload(), {}));
    }
    PackStates(request->mutable_internal_states(), &builder);
    PackStates(request->mutable_external_states(), &builder);
    PackStates(request->mutable_joined_external_states(), &builder);
    builder.Finish();
    ValidateCompanionBatchRpcSize(request->ByteSizeLong(), *attachments);
}

void RestoreResponse(NProto::NCompanion::TRspProcessBatch* response, const std::vector<TSharedRef>& attachments)
{
    ValidateCompanionBatchRpcSize(response->ByteSizeLong(), attachments);
    if (!response->has_data()) {
        return;
    }
    auto* data = response->mutable_data();
    for (auto& group : *data->mutable_output()) {
        THROW_ERROR_EXCEPTION_UNLESS(group.messages_size() == group.message_payload_attachments_size(),
            "Companion output payload references do not match the messages");
        for (int index = 0; index < group.messages_size(); ++index) {
            RestorePayload(group.mutable_messages(index)->mutable_payload(), group.message_payload_attachments(index), attachments);
        }
        group.clear_message_payload_attachments();
    }
    RestoreStates(data->mutable_internal_states(), attachments);
    RestoreStates(data->mutable_external_states(), attachments);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TProtobufString InvokeCompanion(
    const TCompanionProxy& proxy,
    const std::string& method,
    const std::string& body,
    TDuration timeout)
{
    auto invoke = [&]<class TRequest>(const TRequest& request) {
        THROW_ERROR_EXCEPTION_UNLESS(request->ParseFromArray(body.data(), static_cast<int>(body.size())),
            "Invalid companion request");
        request->SetTimeout(timeout);
        if constexpr (std::is_same_v<TRequest, TCompanionProxy::TReqProcessBatchPtr>) {
            PackRequest(request.Get(), &request->Attachments());
        }
        // Invoked on a plain Python client thread with the GIL released.
        auto response = request->Invoke().BlockingGet().ValueOrThrow();
        if constexpr (std::is_same_v<TRequest, TCompanionProxy::TReqProcessBatchPtr>) {
            RestoreResponse(response.Get(), response->Attachments());
        }
        return response->SerializeAsString();
    };

    if (method == "ProcessBatch") {
        return invoke(proxy.ProcessBatch());
    } else if (method == "CompanionInfo") {
        return invoke(proxy.CompanionInfo());
    } else if (method == "PutJob") {
        return invoke(proxy.PutJob());
    } else if (method == "RemoveJob") {
        return invoke(proxy.RemoveJob());
    } else if (method == "ListJobs") {
        return invoke(proxy.ListJobs());
    }
    THROW_ERROR_EXCEPTION("Unknown companion RPC method %Qv", method);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NPythonCompanion
