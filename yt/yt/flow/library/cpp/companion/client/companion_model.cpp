#include "companion_model.h"

#include <yt/yt/flow/library/cpp/companion/proto/companion_service.pb.h>

#include <yt/yt/flow/library/cpp/common/resource.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/timestamp_filter.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <util/generic/map.h>

namespace NYT::NFlow::NCompanion {

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

void ToProto(
    NProto::NCompanion::TStateTimestamp* protoTimestamp,
    const TCompanionStateTimestamp& timestamp)
{
    protoTimestamp->set_column(ToProto<TProtobufString>(timestamp.Spec->Column));
    protoTimestamp->set_units_per_second(GetTimestampUnitsPerSecond(timestamp.Spec->Format));
    if (timestamp.ProtoFieldNumber) {
        protoTimestamp->set_proto_field_number(timestamp.ProtoFieldNumber);
    }

    if (timestamp.ReadOnly) {
        protoTimestamp->set_read_only(true);
    }
}

void FromProto(
    TCompanionStateTimestamp* timestamp,
    const NProto::NCompanion::TStateTimestamp& protoTimestamp)
{
    for (auto format : {ETimestampFormat::Seconds, ETimestampFormat::MilliSeconds, ETimestampFormat::Microseconds}) {
        if (GetTimestampUnitsPerSecond(format) == protoTimestamp.units_per_second()) {
            timestamp->Spec = New<TExternalStateTimestampSpec>();
            timestamp->Spec->Column = FromProto<std::string>(protoTimestamp.column());
            timestamp->Spec->Format = format;
            timestamp->ProtoFieldNumber = protoTimestamp.proto_field_number();
            timestamp->ReadOnly = protoTimestamp.read_only();
            return;
        }
    }

    THROW_ERROR_EXCEPTION("Unsupported number of state timestamp units per second %v",
        protoTimestamp.units_per_second());
}

////////////////////////////////////////////////////////////////////////////////

TStreamSpecsPtr CreateLocalStreamSpecs(
    const THashMap<TStreamId, NTableClient::TTableSchemaPtr>& sourceStreamsSchemas,
    const THashSet<TStreamId>& outputStreamIds,
    const TStreamSpecsPtr& streamSpecs)
{
    auto streamSpecsMap = THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>>();
    // StreamSpecId for the current batch.
    i64 localStreamSpecId = 0;

    // Process source streams.
    for (const auto& [streamId, payloadSchema] : sourceStreamsSchemas) {
        auto streamSpec = New<TStreamSpec>();
        streamSpec->Schema = payloadSchema;
        streamSpecsMap[streamId].emplace(TStreamSpecId(localStreamSpecId++), std::move(streamSpec));
    }

    // Process output streams.
    for (const auto& streamId : outputStreamIds) {
        auto currentStreamSpecId = streamSpecs->GetLastSpecId(streamId);
        auto streamSpec = streamSpecs->GetSpec(currentStreamSpecId);
        streamSpecsMap[streamId].emplace(TStreamSpecId(localStreamSpecId++), std::move(streamSpec));
    }

    return New<TStreamSpecs>(std::move(streamSpecsMap));
}

////////////////////////////////////////////////////////////////////////////////

void TCompanionState::Register(TRegistrar registrar)
{
    registrar.Parameter("payload", &TThis::Payload)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TCompanionResourceInstanceReference::Register(TRegistrar registrar)
{
    registrar.Parameter("resource_id", &TThis::ResourceId);
    registrar.Parameter("incarnation_id", &TThis::IncarnationId);
    registrar.Parameter("configuration_generation", &TThis::ConfigurationGeneration);
    registrar.Parameter("alias", &TThis::Alias)
        .Default();
    registrar.UnrecognizedStrategy(NYTree::EUnrecognizedStrategy::Throw);
}

void ToProto(
    NProto::NCompanion::TCompanionResourceInstanceReference* protoReference,
    const TCompanionResourceInstanceReference& reference)
{
    protoReference->set_resource_id(ToProto<TProtobufString>(reference.ResourceId));
    ToProto(protoReference->mutable_incarnation_id(), reference.IncarnationId);
    protoReference->set_configuration_generation(reference.ConfigurationGeneration);
    if (reference.Alias) {
        protoReference->set_alias(ToProto<TProtobufString>(*reference.Alias));
    }
}

void FromProto(
    TCompanionResourceInstanceReference* reference,
    const NProto::NCompanion::TCompanionResourceInstanceReference& protoReference)
{
    reference->ResourceId = TResourceId(protoReference.resource_id());
    FromProto(&reference->IncarnationId, protoReference.incarnation_id());
    reference->ConfigurationGeneration = protoReference.configuration_generation();
    reference->Alias = protoReference.has_alias()
        ? std::make_optional(TResourceId(protoReference.alias()))
        : std::nullopt;
}

void ToProto(
    NProto::NCompanion::TMessageIdSuffix* protoSuffix,
    const TOutputMessageIdSuffix& suffix)
{
    using TProtoSuffix = NProto::NCompanion::TMessageIdSuffix;

    switch (suffix.GetMode()) {
        case TOutputMessageIdSuffix::EMode::SequenceNumber:
            protoSuffix->set_mode(TProtoSuffix::MIS_SEQUENCE_NUMBER);
            break;
        case TOutputMessageIdSuffix::EMode::PayloadHash:
            protoSuffix->set_mode(TProtoSuffix::MIS_PAYLOAD_HASH);
            break;
        case TOutputMessageIdSuffix::EMode::UserDefined:
            protoSuffix->set_mode(TProtoSuffix::MIS_USER_DEFINED);
            protoSuffix->set_user_defined(suffix.GetValue());
            break;
    }
}

TOutputMessageIdSuffix FromProto(
    const NProto::NCompanion::TMessageIdSuffix& protoSuffix)
{
    using TProtoSuffix = NProto::NCompanion::TMessageIdSuffix;

    switch (protoSuffix.mode()) {
        case TProtoSuffix::MIS_SEQUENCE_NUMBER:
            return TOutputMessageIdSuffix::FromSequenceNumber();
        case TProtoSuffix::MIS_PAYLOAD_HASH:
            return TOutputMessageIdSuffix::FromPayloadHash();
        case TProtoSuffix::MIS_USER_DEFINED:
            return TOutputMessageIdSuffix::FromUserDefined(protoSuffix.user_defined());
    }
    YT_ABORT();
}

////////////////////////////////////////////////////////////////////////////////

TStreamSpecsPtr TCompanionProcessRequest::GetMessageStreamSpecs() const
{
    return OverrideStreamSpecs ? OverrideStreamSpecs : JobStreamSpecs;
}

////////////////////////////////////////////////////////////////////////////////

void TInitResourceCommandArg::Register(TRegistrar registrar)
{
    registrar.Parameter("spec", &TThis::Spec);
    registrar.Parameter("dynamic_spec", &TThis::DynamicSpec);
    registrar.Parameter("incarnation_id", &TThis::IncarnationId);
    registrar.Parameter("incarnation_generation", &TThis::IncarnationGeneration)
        .Default();
    registrar.Parameter("configuration_generation", &TThis::ConfigurationGeneration)
        .Default();
    registrar.Parameter("dependencies", &TThis::Dependencies)
        .Default();
    registrar.Parameter("resource_revision", &TThis::ResourceRevision)
        .Default();
    registrar.UnrecognizedStrategy(NYTree::EUnrecognizedStrategy::Throw);
}

void TUnloadResourceCommandArg::Register(TRegistrar registrar)
{
    registrar.Parameter("incarnation_id", &TThis::IncarnationId);
    registrar.Parameter("incarnation_generation", &TThis::IncarnationGeneration)
        .Default();
    registrar.UnrecognizedStrategy(NYTree::EUnrecognizedStrategy::Throw);
}

} // namespace NYT::NFlow::NCompanion
