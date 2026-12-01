#pragma once

#include <yt/yt/flow/library/cpp/common/public.h>

namespace google::protobuf {

class Message;
class FieldDescriptor;

} // namespace google::protobuf

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

TSystemTimestamp ParseToSystemTimestamp(const NTableClient::TUnversionedValue& value, ETimestampFormat format);
TSystemTimestamp ParseToSystemTimestamp(
    const google::protobuf::Message& message,
    const google::protobuf::FieldDescriptor* field,
    ETimestampFormat format);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
