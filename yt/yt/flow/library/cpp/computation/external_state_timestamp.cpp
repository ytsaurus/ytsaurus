#include "external_state_timestamp.h"

#include <yt/yt/flow/library/cpp/common/timestamp_filter.h>

#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/misc/error.h>

#include <google/protobuf/message.h>

#include <limits>

namespace NYT::NFlow {

using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

TSystemTimestamp ParseToSystemTimestamp(const TUnversionedValue& value, ETimestampFormat format)
{
    ui64 timestamp;
    switch (value.Type) {
        case EValueType::Null:
            return ZeroSystemTimestamp;
        case EValueType::Int64:
            if (value.Data.Int64 < 0) {
                THROW_ERROR_EXCEPTION("Negative state timestamp %v",
                    value.Data.Int64);
            }
            timestamp = static_cast<ui64>(value.Data.Int64);
            break;
        case EValueType::Uint64:
            timestamp = value.Data.Uint64;
            break;
        default:
            THROW_ERROR_EXCEPTION("Expected an integer state timestamp, got %Qlv",
                value.Type);
    }
    return TSystemTimestamp(timestamp / GetTimestampUnitsPerSecond(format));
}

TSystemTimestamp ParseToSystemTimestamp(
    const google::protobuf::Message& message,
    const google::protobuf::FieldDescriptor* field,
    ETimestampFormat format)
{
    using TField = google::protobuf::FieldDescriptor;
    const auto* reflection = message.GetReflection();
    if (!reflection->HasField(message, field)) {
        return ZeroSystemTimestamp;
    }
    switch (field->cpp_type()) {
        case TField::CPPTYPE_INT32:
            return ParseToSystemTimestamp(MakeUnversionedInt64Value(reflection->GetInt32(message, field)), format);
        case TField::CPPTYPE_INT64:
            return ParseToSystemTimestamp(MakeUnversionedInt64Value(reflection->GetInt64(message, field)), format);
        case TField::CPPTYPE_UINT32:
            return ParseToSystemTimestamp(MakeUnversionedUint64Value(reflection->GetUInt32(message, field)), format);
        case TField::CPPTYPE_UINT64:
            return ParseToSystemTimestamp(MakeUnversionedUint64Value(reflection->GetUInt64(message, field)), format);
        default:
            THROW_ERROR_EXCEPTION("Expected an integer timestamp field, got %Qv",
                field->full_name());
    }
}

namespace {

template <class T>
T EncodeTimestamp(TSystemTimestamp timestamp, ETimestampFormat format)
{
    auto multiplier = GetTimestampUnitsPerSecond(format);
    THROW_ERROR_EXCEPTION_IF(timestamp.Underlying() > static_cast<ui64>(std::numeric_limits<T>::max()) / multiplier,
        "State timestamp %v is out of range for %v in %Qlv",
        timestamp,
        TypeName<T>(),
        format);
    return static_cast<T>(timestamp.Underlying() * multiplier);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TUnversionedValue MakeStateTimestampValue(TSystemTimestamp timestamp, ETimestampFormat format, EValueType type)
{
    switch (type) {
        case EValueType::Int64:
            return MakeUnversionedInt64Value(EncodeTimestamp<i64>(timestamp, format));
        case EValueType::Uint64:
            return MakeUnversionedUint64Value(EncodeTimestamp<ui64>(timestamp, format));
        default:
            THROW_ERROR_EXCEPTION("Expected an integer state timestamp, got %Qlv",
                type);
    }
}

void SetProtoStateTimestamp(
    google::protobuf::Message* message,
    const google::protobuf::FieldDescriptor* field,
    TSystemTimestamp timestamp,
    ETimestampFormat format)
{
    using TField = google::protobuf::FieldDescriptor;
    const auto* reflection = message->GetReflection();
    if (timestamp == ZeroSystemTimestamp) {
        reflection->ClearField(message, field);
        return;
    }

    switch (field->cpp_type()) {
        case TField::CPPTYPE_INT32:
            return reflection->SetInt32(message, field, EncodeTimestamp<i32>(timestamp, format));
        case TField::CPPTYPE_INT64:
            return reflection->SetInt64(message, field, EncodeTimestamp<i64>(timestamp, format));
        case TField::CPPTYPE_UINT32:
            return reflection->SetUInt32(message, field, EncodeTimestamp<ui32>(timestamp, format));
        case TField::CPPTYPE_UINT64:
            return reflection->SetUInt64(message, field, EncodeTimestamp<ui64>(timestamp, format));
        default:
            THROW_ERROR_EXCEPTION("Expected an integer timestamp field, got %Qv",
                field->full_name());
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
