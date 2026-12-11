#pragma once

#include "private.h"

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

class TReverseBitReader
{
public:
    TReverseBitReader(const ui8* data, size_t size, i64 bitsLeft);

    static TReverseBitReader FromStream(const ui8* data, size_t size);

    ui64 Peek(int count) const;
    void Skip(int count);
    ui64 Read(int count);
    i64 GetBitsLeft() const;

private:
    const ui8* const Data_;
    const size_t Size_;
    i64 BitsLeft_;

    ui64 Extract(i64 position, int count) const;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail

#define REVERSE_BIT_READER_INL_H_
#include "reverse_bit_reader-inl.h"
#undef REVERSE_BIT_READER_INL_H_
