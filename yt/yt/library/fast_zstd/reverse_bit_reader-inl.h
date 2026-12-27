#ifndef REVERSE_BIT_READER_INL_H_
#error "Direct inclusion of this file is not allowed, include reverse_bit_reader.h"
// For the sake of sane code completion.
#include "reverse_bit_reader.h"
#endif

#include "helpers.h"

#include <bit>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

inline TReverseBitReader::TReverseBitReader(const ui8* data, size_t size, i64 bitsLeft)
    : Data_(data)
    , Size_(size)
    , BitsLeft_(bitsLeft)
{ }

inline TReverseBitReader TReverseBitReader::FromStream(const ui8* data, size_t size)
{
    if (size == 0 || data[size - 1] == 0) {
        ThrowFailureException("bitstream has no end mark");
    }
    int endMarkBit = std::bit_width(data[size - 1]) - 1;
    return TReverseBitReader(data, size, static_cast<i64>(size) * 8 - 8 + endMarkBit);
}

inline ui64 TReverseBitReader::Peek(int count) const
{
    if (count == 0) {
        return 0;
    }
    i64 position = BitsLeft_ - count;
    if (position >= 0) {
        return Extract(position, count);
    }
    if (BitsLeft_ <= 0) {
        return 0;
    }
    return Extract(0, BitsLeft_) << -position;
}

inline void TReverseBitReader::Skip(int count)
{
    BitsLeft_ -= count;
}

inline ui64 TReverseBitReader::Read(int count)
{
    auto value = Peek(count);
    Skip(count);
    return value;
}

inline i64 TReverseBitReader::GetBitsLeft() const
{
    return BitsLeft_;
}

inline ui64 TReverseBitReader::Extract(i64 position, int count) const
{
    size_t byte = position >> 3;
    ui64 word = 0;
    if (byte + 8 <= Size_) [[likely]] {
        word = Load64(Data_ + byte);
    } else {
        for (size_t index = 0; byte + index < Size_; ++index) {
            word |= static_cast<ui64>(Data_[byte + index]) << (8 * index);
        }
    }
    return (word >> (position & 7)) & ((1ull << count) - 1);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail
