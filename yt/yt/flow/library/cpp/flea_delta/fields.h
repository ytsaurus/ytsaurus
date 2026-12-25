#pragma once

#include "wire.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

struct TField
{
    const char* Data;
    ui32 Tag;
    ui32 Size : 28;
    ui32 Offset : 4;

    std::string_view Wire() const
    {
        return {Data, Size};
    }

    ui32 Kind() const
    {
        return Tag & 7;
    }

    std::string_view Payload() const
    {
        return {Data + Offset, static_cast<size_t>(Size - Offset)};
    }

    ui64 Value() const
    {
        const auto bytes = Payload();
        if (Kind() != 0) {
            return LoadFixed(bytes.data(), bytes.size());
        }
        return LoadVarint(bytes);
    }
};

using TFields = TStackVec<TField, 16>;

bool ReadLong(std::string_view& bytes, ui32& result);

Y_FORCE_INLINE bool ReadPrefix(std::string_view& bytes, ui32& value)
{
    if (bytes.empty()) {
        return false;
    }
    const auto low = static_cast<ui8>(bytes[0]);
    if (low < 128) {
        value = low;
        bytes.remove_prefix(1);
        return true;
    }
    if (bytes.size() > 1 && static_cast<ui8>(bytes[1]) < 128) {
        const ui32 high = bytes[1];
        value = (low & 127) | (high << 7);
        bytes.remove_prefix(2);
        return high != 0;
    }
    return ReadLong(bytes, value);
}

Y_FORCE_INLINE bool ReadWireField(std::string_view& wire, TField& field)
{
    const char* start = wire.data();
    ui32 tag;
    if (!ReadPrefix(wire, tag) || !(tag >> 3)) {
        return false;
    }
    const char* payload = wire.data();
    if ((tag & 7) == 0) {
        if (!SkipNumber(wire)) {
            return false;
        }
    } else {
        ui32 size;
        switch (tag & 7) {
            case 1:
                size = 8;
                break;
            case 5:
                size = 4;
                break;
            case 2:
                if (!ReadPrefix(wire, size)) {
                    return false;
                }
                payload = wire.data();
                break;
            default:
                return false;
        }
        if (size > wire.size()) {
            return false;
        }
        wire.remove_prefix(size);
    }
    field = {start, tag, static_cast<ui32>(wire.data() - start), static_cast<ui32>(payload - start)};
    return true;
}

bool Split(std::string_view wire, TFields& fields, TWorkBudget& budget);
std::string_view GetWireRange(const TFields& fields, ui32 first, ui32 end);

enum EAction : ui32
{
    Update,
    Remove,
    Add,
    TakeFromTail,
    InsertFromPrevious,
    InsertFromCurrent,
};

struct TAction
{
    EAction Kind;
    ui32 Count;
};

struct TTail
{
    ui32 Tag = 0;
    ui32 End = 0;

    void Update(const TFields& fields, ui32 src)
    {
        if (src < fields.size() && fields[src].Tag != Tag) {
            Tag = fields[src].Tag;
            End = src + 1;
            while (End < fields.size() && fields[End].Tag == Tag) {
                ++End;
            }
        }
    }
};

TAction Choose(const TFields& base, const TFields& value, ui32 src, ui32 dst, ui32 tail, bool matchByKey = false);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
