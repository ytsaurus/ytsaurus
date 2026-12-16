#pragma once

#ifndef STATE_CODEC_INL_H_
    #error "Direct inclusion of this file is not allowed, include state_codec.h"
    // For the sake of sane code completion.
    #include "state_codec.h"
#endif

#include <yt/yt/core/misc/error.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <library/cpp/yt/misc/cast.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

constexpr auto IsEmptyStatePayload = [] (const auto& statePayload) {
    if constexpr (requires { statePayload.Empty(); }) {
        return statePayload.Empty();
    } else if constexpr (requires { !statePayload; }) {
        return !statePayload;
    } else {
        return statePayload.empty();
    }
};

//! The payload's single boundary copy into the wire message; ref payloads
//! are pre-encoded bytes, other payload types encode via their ToProto.
inline void SetProtoStatePayload(TProtobufString* protoPayload, const TSharedRef& state)
{
    protoPayload->assign(state.Begin(), state.Size());
}

template <typename TStatePayload>
void SetProtoStatePayload(TProtobufString* protoPayload, const TStatePayload& state)
{
    *protoPayload = NYT::ToProto<TProtobufString>(state);
}

//! The payload's exit from the wire message. A ref payload takes at most one
//! buffer copy (none when TString is refcounted) and travels shared past it.
template <typename TStatePayload>
TStatePayload GetProtoStatePayload(const TProtobufString& protoPayload)
{
    if constexpr (std::is_same_v<TStatePayload, TSharedRef>) {
        return TSharedRef::FromString(TString(protoPayload));
    } else {
        return NYT::FromProto<TStatePayload>(protoPayload);
    }
}

template <typename TStatePayload, typename TProtoItem>
TStatePayload ParseStatePayload(const TProtoItem& item, const std::vector<TSharedRef>* attachments)
{
    if (!item.has_state_attachment()) {
        return GetProtoStatePayload<TStatePayload>(item.state());
    }

    THROW_ERROR_EXCEPTION_UNLESS(attachments && !item.reset() && !item.has_state(), NRpc::EErrorCode::ProtocolError, "Invalid attached companion state value");

    auto payload = GetBatchAttachment(*attachments, item.state_attachment());
    if constexpr (std::is_same_v<TStatePayload, TSharedRef>) {
        return payload;
    } else {
        return NYT::FromProto<TStatePayload>(TProtobufString(payload.Begin(), payload.Size()));
    }
}

} // namespace NDetail

template <typename TStatePayload, typename TProtoState>
void SerializeStateHolder(
    TProtoState* protoState,
    const TStateHolder<TStatePayload>& state,
    EStateDirection direction)
{
    SerializeStateHolder(protoState, state, direction, nullptr);
}

template <typename TStatePayload, typename TProtoState>
void SerializeStateHolder(
    TProtoState* protoState,
    const TStateHolder<TStatePayload>& state,
    EStateDirection direction,
    std::vector<TSharedRef>* attachments)
{
    TBatchAttachmentBuilder builder(attachments);
    SerializeStateHolder(protoState, &builder, state, direction);
    builder.Finish();
}

template <typename TStatePayload, typename TProtoState>
void SerializeStateHolder(
    TProtoState* protoState,
    TBatchAttachmentBuilder* attachments,
    const TStateHolder<TStatePayload>& state,
    EStateDirection direction)
{
    protoState->set_name(NYT::ToProto<TProtobufString>(state.StateName));
    if (state.Schema) {
        protoState->set_schema(NYT::ToProto(NYson::ConvertToYsonString(state.Schema)));
    }
    // The default format is left unset so the wire bytes of existing pipelines
    // stay unchanged.
    if (state.Format != EStateFormat::SimpleRow) {
        protoState->set_format(ToUnderlying(state.Format));
    }
    if (!state.ProtoType.empty()) {
        protoState->set_proto_type(NYT::ToProto<TProtobufString>(state.ProtoType));
    }

    if (direction == EStateDirection::Request && state.Timestamp.Spec) {
        ToProto(protoState->mutable_timestamp(), state.Timestamp);
    }

    for (const auto& item : state.StateItems) {
        // An empty payload is legitimate for a proto state: a message whose
        // fields are all defaults serializes to zero bytes.
        if (direction == EStateDirection::Response &&
            !item.Reset &&
            state.Format != EStateFormat::Proto &&
            NDetail::IsEmptyStatePayload(item.State))
        {
            THROW_ERROR_EXCEPTION("Empty state value for non-reset state %Qv",
                state.StateName)
                .With("key", item.Key);
        }
        auto* protoItem = protoState->add_stateitems();
        NYT::ToProto(protoItem->mutable_key(), item.Key);
        protoItem->set_reset(item.Reset);
        if (!item.Reset) {
            if (attachments->IsEnabled()) {
                auto* slice = protoItem->mutable_state_attachment();
                if constexpr (std::is_same_v<TStatePayload, TSharedRef> || std::is_same_v<TStatePayload, std::string>) {
                    attachments->Add(slice, item.State);
                } else {
                    attachments->AddEncoded(slice, NYT::ToProto<TProtobufString>(item.State));
                }
            } else {
                NDetail::SetProtoStatePayload(protoItem->mutable_state(), item.State);
            }
        }
    }
}

template <typename TStatePayload, typename TProtoState>
TStateHolder<TStatePayload> ParseStateHolder(
    const TProtoState& protoState,
    EStateDirection direction)
{
    return ParseStateHolder<TStatePayload>(protoState, direction, nullptr);
}

template <typename TStatePayload, typename TProtoState>
TStateHolder<TStatePayload> ParseStateHolder(
    const TProtoState& protoState,
    EStateDirection direction,
    const std::vector<TSharedRef>* attachments)
{
    TStateHolder<TStatePayload> holder;
    holder.StateName = NYT::FromProto<TStateName>(protoState.name());
    holder.Format = CheckedEnumCast<EStateFormat>(protoState.format());
    holder.ProtoType = NYT::FromProto<std::string>(protoState.proto_type());
    if (direction == EStateDirection::Request && protoState.has_timestamp()) {
        FromProto(&holder.Timestamp, protoState.timestamp());
    }

    if (direction == EStateDirection::Request &&
        protoState.has_schema() &&
        !protoState.schema().empty())
    {
        holder.Schema = NYTree::ConvertTo<NTableClient::TTableSchemaPtr>(
            NYson::TYsonStringBuf(protoState.schema()));
    }
    holder.StateItems.reserve(protoState.stateitems_size());
    for (const auto& protoItem : protoState.stateitems()) {
        auto item = TStateItem<TStatePayload>{
            .Key = NYT::FromProto<TKey>(protoItem.key()),
            .Reset = protoItem.reset(),
            .State = NDetail::ParseStatePayload<TStatePayload>(protoItem, attachments),
        };
        // See SerializeStateHolder: a proto state may legitimately be empty.
        if (direction == EStateDirection::Response &&
            !item.Reset &&
            holder.Format != EStateFormat::Proto &&
            NDetail::IsEmptyStatePayload(item.State))
        {
            THROW_ERROR_EXCEPTION("Empty state value for non-reset state %Qv",
                holder.StateName)
                .With("key", item.Key);
        }
        holder.StateItems.push_back(std::move(item));
    }
    return holder;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
