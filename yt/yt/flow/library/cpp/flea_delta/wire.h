#pragma once

#include "output.h"

#include <google/protobuf/io/coded_stream.h>

#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

using TWireInput = google::protobuf::io::CodedInputStream;
using TWireOutput = google::protobuf::io::CodedOutputStream;

// Bound the indexes and repeated visits to a base row used as an insertion template.
// On exhaustion the writer can still encode arbitrary wire bytes.
class TWorkBudget
{
public:
    explicit TWorkBudget(size_t limit = 1u << 18)
        : Left_(limit)
    {
    }

    bool Take(size_t count = 1)
    {
        if (count > Left_) {
            return false;
        }
        Left_ -= count;
        return true;
    }

private:
    size_t Left_;
};

inline bool ReadCanonical(TWireInput& input, std::string_view bytes, ui64& value)
{
    const int start = input.CurrentPosition();
    if (!input.ReadVarint64(&value)) {
        return false;
    }
    const int width = input.CurrentPosition() - start;
    // A terminating tenth byte greater than one can be truncated by ReadVarint64.
    return width == static_cast<int>(TWireOutput::VarintSize64(value)) &&
        (width < 10 || bytes[start + 9] == 1);
}

// Unchanged varints need only a boundary and a canonical representation.
Y_FORCE_INLINE bool SkipNumber(std::string_view& bytes)
{
    if (bytes.empty()) {
        return false;
    }
    if (static_cast<ui8>(bytes.front()) < 128) {
        bytes.remove_prefix(1);
        return true;
    }
    if (bytes.size() >= sizeof(ui64)) {
        const ui64 end = ~LittleToHost(ReadUnaligned<ui64>(bytes.data())) & 0x8080808080808080ull;
        if (end) {
            const ui32 index = std::countr_zero(end) / 8;
            const bool canonical = bytes[index] != 0;
            bytes.remove_prefix(index + 1);
            return canonical;
        }
    }
    TWireInput input(reinterpret_cast<const ui8*>(bytes.data()), bytes.size());
    ui64 value;
    if (!ReadCanonical(input, bytes, value)) {
        return false;
    }
    bytes.remove_prefix(input.CurrentPosition());
    return true;
}

inline ui64 LoadVarint(std::string_view bytes)
{
    if (bytes.size() == 1) {
        return static_cast<ui8>(bytes[0]);
    }
    TWireInput input(reinterpret_cast<const ui8*>(bytes.data()), bytes.size());
    ui64 value;
    Require(input.ReadVarint64(&value));
    return value;
}

inline void AppendNumber(TOutput& out, ui64 value, ui32 width)
{
    if (width) {
        const ui64 little = HostToLittle(value);
        out.Append({reinterpret_cast<const char*>(&little), width});
    } else {
        ui8 bytes[10];
        const auto* end = TWireOutput::WriteVarint64ToArray(value, bytes);
        out.Append({reinterpret_cast<const char*>(bytes), static_cast<size_t>(end - bytes)});
    }
}

inline ui64 LoadFixed(const char* data, ui32 width)
{
    return width == 4 ? LittleToHost(ReadUnaligned<ui32>(data)) : LittleToHost(ReadUnaligned<ui64>(data));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
