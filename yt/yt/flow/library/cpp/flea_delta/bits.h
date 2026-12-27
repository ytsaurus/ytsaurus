#pragma once

#include "private.h"

#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

#include <algorithm>
#include <utility>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

class TBitWriter
{
public:
    static constexpr bool Reading = false;

    explicit TBitWriter(ui8 marker)
    {
        Local_[0] = static_cast<char>(marker);
    }

    ui32 Bits(ui32 value, ui32 count)
    {
        Put(value, count);
        return value;
    }

    ui32 Number(ui32 value, ui32 width)
    {
        const auto escape = (1u << width) - 1;
        Put(std::min(value, escape), width);
        if (value >= escape) {
            WriteLong(value);
        }
        return value;
    }

    Y_FORCE_INLINE void Put(ui32 value, ui32 bits)
    {
        Y_ASSERT(bits <= 32 && !(static_cast<ui64>(value) >> bits));
        Pending_ |= static_cast<ui64>(value) << Used_;
        Used_ += bits;
        if (Used_ >= 32) {
            Store(4);
            Used_ -= 32;
            Pending_ >>= 32;
        }
    }

    void WriteLong(ui32 value)
    {
        while (value >= 128) {
            Put((value & 127) | 128, 8);
            value >>= 7;
        }
        Put(value, 8);
    }

    std::string Finish() &&
    {
        if (Used_) {
            Store((Used_ + 7) / 8);
        }
        Bytes_.append(Local_, Cursor_);
        return std::move(Bytes_);
    }

private:
    Y_FORCE_INLINE void Store(ui32 count)
    {
        if (Y_UNLIKELY(Cursor_ + 4 > sizeof(Local_))) {
            Flush();
        }
        WriteUnaligned<ui32>(Local_ + Cursor_, HostToLittle(static_cast<ui32>(Pending_)));
        Cursor_ += count;
    }

    Y_NO_INLINE void Flush()
    {
        Bytes_.append(Local_, Cursor_);
        Cursor_ = 0;
    }

    std::string Bytes_;
    char Local_[256]{};
    ui32 Cursor_ = 1;
    ui64 Pending_ = 0;
    ui32 Used_ = 0;
};

class TBitReader
{
public:
    static constexpr bool Reading = true;

    explicit TBitReader(std::string_view padded)
        : Data_(padded.data())
    {
        Require(padded.size() >= sizeof(ui64));
        End_ = (padded.size() - sizeof(ui64)) * 8;
    }

    Y_FORCE_INLINE ui64 Look() const
    {
        // The verified checksum provides eight readable bytes after the payload.
        return LittleToHost(ReadUnaligned<ui64>(Data_ + (Pos_ >> 3))) >> (Pos_ & 7);
    }

    Y_FORCE_INLINE void Advance(ui32 bits)
    {
        Pos_ += bits;
        Require(Pos_ <= End_);
    }

    Y_FORCE_INLINE ui32 Get(ui32 bits)
    {
        Y_ASSERT(bits <= 32);
        const auto word = Look();
        Advance(bits);
        return word & ((ui64{1} << bits) - 1);
    }

    ui32 Bits(ui32, ui32 count)
    {
        return Get(count);
    }

    ui32 Number(ui32, ui32 width)
    {
        const auto value = Get(width);
        if (value != (1u << width) - 1) {
            return value;
        }
        const auto result = ReadLong();
        Require(result >= value);
        return result;
    }

    ui32 ReadLong()
    {
        ui32 value = 0;
        for (ui32 shift = 0; shift < 28; shift += 7) {
            const auto byte = Get(8);
            value |= (byte & 127) << shift;
            if (byte < 128) {
                Require(!shift || byte);
                return value;
            }
        }
        InvalidPatch();
    }

    ui32 BitsLeft() const
    {
        return End_ - Pos_;
    }

    void Finish()
    {
        const auto padding = BitsLeft();
        Require(padding < 8 && !Get(padding));
    }

private:
    const char* Data_;
    ui32 End_;
    ui32 Pos_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
