#include "external_state_timestamp.h"

#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/misc/error.h>

#include <google/protobuf/message.h>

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
    switch (format) {
        case ETimestampFormat::Seconds:
            return TSystemTimestamp(timestamp);
        case ETimestampFormat::MilliSeconds:
            return TSystemTimestamp(timestamp / 1000);
        default:
            THROW_ERROR_EXCEPTION("Unsupported state timestamp format %Qlv",
                format);
    }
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

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
