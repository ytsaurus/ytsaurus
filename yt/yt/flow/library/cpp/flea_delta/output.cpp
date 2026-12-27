#include "output.h"

#include <google/protobuf/io/coded_stream.h>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

void TOutput::EndLongLength(size_t offset, size_t size)
{
    ui8 bytes[5];
    const auto* end = google::protobuf::io::CodedOutputStream::WriteVarint32ToArray(size, bytes);
    const size_t extra = end - bytes - 1;
    Extend(extra);
    auto* start = Owned_.data() + offset;
    std::memmove(start + 1 + extra, start + 1, size);
    std::memcpy(start, bytes, extra + 1);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
