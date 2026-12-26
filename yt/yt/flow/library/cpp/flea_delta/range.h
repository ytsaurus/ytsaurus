#pragma once

#include "private.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <algorithm>
#include <array>
#include <bit>
#include <initializer_list>
#include <utility>

#if defined(__SSE2__)
    #include <emmintrin.h>
#endif

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

inline constexpr ui32 MinRange = 1u << 24;

class TRangeWriter
{
public:
    static constexpr bool Reading = false;

    explicit TRangeWriter(EMode mode)
        : Mode_(mode)
        , Range_(static_cast<ui32>(mode) << 24)
    {
        Y_ASSERT(mode == EMode::Fields || mode == EMode::Bytes);
    }

    ui32 Bounded(ui32 value, ui32 bound)
    {
        Y_ASSERT(value < bound);
        Write(value, 1, bound);
        return value;
    }

    void Write(ui32 start, ui32 count, ui32 total)
    {
        const ui32 step = Range_ / total;
        Advance(start * step);
        Range_ = count * step;
        Normalize();
    }

    ui64 Bits(ui64 value, ui32 width)
    {
        const auto original = value;
        while (width > 16) {
            const ui32 high = (width - 1) % 16 + 1;
            width -= high;
            Uniform(static_cast<ui32>(value >> width), high);
            value &= (ui64{1} << width) - 1;
        }
        Uniform(static_cast<ui32>(value), width);
        return original;
    }

    size_t Size() const
    {
        return Data_.size();
    }

    // A trial starts in the same interval. One extra byte absorbs a possible
    // carry into the existing prefix, which stays untouched until commit.
    TRangeWriter Fork() const
    {
        TRangeWriter trial(Mode_);
        trial.Range_ = Range_;
        trial.Low_ = Low_;
        trial.Data_.push_back(0);
        return trial;
    }

    bool ShorterThan(const TRangeWriter& other, size_t rawBytes = 0) const
    {
        const size_t size = other.Size() + rawBytes;
        const ui32 range = rawBytes ? other.Range_ & ~0xffu : other.Range_;
        return Size() < size || (Size() == size && Range_ > range);
    }

    void Commit(const TRangeWriter& trial)
    {
        Y_ASSERT(trial.Data_.front() == 0 || trial.Data_.front() == 1);
        if (trial.Data_.front()) {
            Carry();
        }
        Data_.insert(Data_.end(), trial.Data_.begin() + 1, trial.Data_.end());
        Low_ = trial.Low_;
        Range_ = trial.Range_;
    }

    std::string Finish() &&
    {
        // If zero padding alone lands in the interval, no final byte is necessary.
        if (!Data_.empty() && 0u - Low_ < Range_) {
            Advance(0u - Low_);
        } else {
            Advance(Range_ - 1);
            Data_.push_back(static_cast<char>(Low_ >> 24));
        }
        Y_ASSERT(static_cast<ui8>(Data_.front()) < static_cast<ui8>(Mode_));
        Data_.front() |= static_cast<ui8>(Mode_);
        return {Data_.data(), Data_.size()};
    }

private:
    void Uniform(ui32 value, ui32 width)
    {
        Y_ASSERT(value < (1u << width));
        Range_ >>= width;
        Advance(value * Range_);
        Normalize();
    }

    void Advance(ui32 amount)
    {
        Low_ += amount;
        if (Low_ < amount) {
            Carry();
        }
    }

    void Carry()
    {
        size_t i = Data_.size();
        do {
            Y_ASSERT(i > 0);
            --i;
            Data_[i] = static_cast<char>(static_cast<ui8>(Data_[i]) + 1);
        } while (Data_[i] == 0);
    }

    Y_FORCE_INLINE void Normalize()
    {
        while (Range_ < MinRange) {
            Data_.push_back(static_cast<char>(Low_ >> 24));
            Low_ <<= 8;
            Range_ <<= 8;
        }
    }

    EMode Mode_;
    ui32 Low_ = 0;
    ui32 Range_;
    TStackVec<char, 128> Data_;
};

class TRangeReader
{
public:
    static constexpr bool Reading = true;

    explicit TRangeReader(std::string_view frame)
        : Data_(frame)
    {
        Require(!Data_.empty());
        const auto mode = FrameMode(Data_.front());
        Require(mode == EMode::Fields || mode == EMode::Bytes);
        Range_ = static_cast<ui32>(mode) << 24;
        Value_ = static_cast<ui8>(Data_.front()) - static_cast<ui8>(mode);
        Position_ = 1;
        for (ui32 i = 0; i < 3; ++i) {
            NextByte();
        }
    }

    template <size_t N>
    Y_FORCE_INLINE ui32 Read(const std::array<ui16, N>& counts, ui32 total, ui32 symbols = N)
    {
        const ui32 step = Range_ / total;
        ui32 value = Value_;
        ui32 index = 0;
        ui32 size = step * counts[0];
        if constexpr (N == 2) {
            if (value >= size) {
                Require(symbols > 1);
                value -= size;
                size = step * counts[1];
                Require(value < size);
                index = 1;
            }
        } else {
            while (value >= size) {
                value -= size;
                Require(++index < symbols);
                size = step * counts[index];
            }
        }
        Value_ = value;
        Range_ = size;
        Normalize();
        return index;
    }

    ui32 Bounded(ui32, ui32 bound)
    {
        Range_ /= bound;
        const ui32 value = Value_ / Range_;
        Require(value < bound);
        Value_ -= value * Range_;
        Normalize();
        return value;
    }

    ui64 Bits(ui64, ui32 width)
    {
        ui64 value = 0;
        while (width > 16) {
            const ui32 high = (width - 1) % 16 + 1;
            width -= high;
            value = (value << high) | Uniform(high);
        }
        return (value << width) | Uniform(width);
    }

    size_t BytesLeft() const
    {
        return Data_.size() + 4 - Position_;
    }

    void ReadBytes(char* dst, size_t count)
    {
        for (size_t i = 0; i < count; ++i) {
            dst[i] = static_cast<char>(Uniform(8));
        }
    }

    void Finish() const
    {
        if (Position_ != Data_.size() + 4) {
            Require(Position_ == Data_.size() + 3 && Range_ - Value_ <= MinRange);
            const ui32 last = static_cast<ui8>(Data_.back());
            Require(Data_.size() == 1 || Value_ < (last << 24));
        }
    }

private:
    ui32 Uniform(ui32 width)
    {
        Range_ >>= width;
        const ui32 value = Value_ / Range_;
        Require(value < (1u << width));
        Value_ -= value * Range_;
        Normalize();
        return value;
    }

    void NextByte()
    {
        Value_ <<= 8;
        if (Position_ < Data_.size()) {
            Value_ |= static_cast<ui8>(Data_[Position_]);
        } else {
            Require(Position_ < Data_.size() + 4);
        }
        ++Position_;
    }

    Y_NO_INLINE void NormalizeMore()
    {
        do {
            Range_ <<= 8;
            NextByte();
        } while (Range_ < MinRange);
    }

    Y_FORCE_INLINE void Normalize()
    {
        if (Range_ < MinRange) {
            Range_ <<= 8;
            NextByte();
            if (Y_UNLIKELY(Range_ < MinRange)) {
                NormalizeMore();
            }
        }
    }

    std::string_view Data_;
    ui32 Position_;
    ui32 Value_;
    ui32 Range_;
};

template <size_t N, ui32 Step = 2>
class TModel
{
public:
    Y_FORCE_INLINE constexpr TModel(std::initializer_list<ui16> weights = {})
    {
        Y_ASSERT(weights.size() <= N);
        const auto first = std::copy(weights.begin(), weights.end(), Counts_.begin());
        std::fill(first, Counts_.end(), 1);
        Total_ = N - weights.size();
        for (ui16 count : weights) {
            Y_ASSERT(count);
            Total_ += count;
        }
    }

    // The reader ignores the proposed symbol. Both sides advance the same model.
    template <class TStream>
    Y_FORCE_INLINE ui32 Symbol(TStream& stream, ui32 value = 0, ui32 weight = Step)
    {
        return Subset(stream, N, value, weight);
    }

    // Only the first count symbols are legal in this context.
    template <class TStream>
    Y_FORCE_INLINE ui32 Subset(TStream& stream, ui32 count, ui32 value, ui32 weight = Step)
    {
        Y_ASSERT(count && count <= N);
        const ui32 total = count == N ? Total_ : Prefix(count);
        if constexpr (TStream::Reading) {
            value = stream.Read(Counts_, total, count);
        } else {
            Y_ASSERT(value < count);
            stream.Write(Prefix(value), Counts_[value], total);
        }
        Update(value, weight);
        return value;
    }

    // The base bounds the skip. Neither a longer code nor an offset past
    // the end of the last bucket needs any probability mass.
    template <class TStream>
    ui32 Position(TStream& stream, ui32 limit, ui32 value = 0, ui32 weight = Step)
    {
        const ui32 last = std::bit_width(limit);
        if (last >= N - 1) {
            return Integer(stream, value, weight);
        }

        const auto width = Subset(stream, last + 1, std::bit_width(value), weight);
        if (width <= 1) {
            return width;
        }
        const ui32 lead = 1u << (width - 1);
        if (width != last) {
            return lead | stream.Bits(value & (lead - 1), width - 1);
        }
        return lead + stream.Bounded(value - lead, limit + 1 - lead);
    }

    template <class TStream>
    ui32 Integer(TStream& stream, ui32 value = 0, ui32 weight = Step)
    {
        const ui32 proposed = std::bit_width(value);
        const ui32 symbol = std::min<ui32>(proposed, N - 1);
        ui32 width = Symbol(stream, symbol, weight);
        if (width == N - 1) {
            width += stream.Bits(proposed - symbol, 5);
            Require(width <= 28);
        }
        if (width < 2) {
            return width;
        }
        const ui32 lead = 1u << (width - 1);
        return lead | stream.Bits(value & (lead - 1), width - 1);
    }

    void Update(ui32 symbol, ui32 weight = Step)
    {
        Counts_[symbol] += weight;
        Total_ += weight;
        if (Y_UNLIKELY(Total_ >= 2048)) {
            Rescale();
        }
    }

private:
    Y_FORCE_INLINE ui32 Prefix(ui32 n) const
    {
        if constexpr (N == 2) {
            return n == 2 ? Total_ : n * Counts_[0];
        }
#if defined(__SSE2__)
        // The total stays below the rescale threshold, so 16-bit lanes suffice.
        if constexpr (N >= 8) {
            if (n <= (N < 16 ? 8 : 16)) {
                const auto value = _mm_set1_epi16(n);
                const auto low = _mm_loadu_si128(reinterpret_cast<const __m128i*>(Counts_.data()));
                auto sum = _mm_and_si128(low, _mm_cmpgt_epi16(value, _mm_setr_epi16(0, 1, 2, 3, 4, 5, 6, 7)));
                if constexpr (N >= 16) {
                    const auto high = _mm_loadu_si128(reinterpret_cast<const __m128i*>(Counts_.data() + 8));
                    sum = _mm_add_epi16(sum, _mm_and_si128(high, _mm_cmpgt_epi16(value, _mm_setr_epi16(8, 9, 10, 11, 12, 13, 14, 15))));
                }
                sum = _mm_add_epi16(sum, _mm_srli_si128(sum, 8));
                sum = _mm_add_epi16(sum, _mm_srli_si128(sum, 4));
                sum = _mm_add_epi16(sum, _mm_srli_si128(sum, 2));
                return _mm_extract_epi16(sum, 0);
            }
        }
#endif
        ui32 start = 0;
        for (ui32 i = 0; i < n; ++i) {
            start += Counts_[i];
        }
        return start;
    }

    Y_NO_INLINE void Rescale()
    {
        Total_ = 0;
        for (auto& count : Counts_) {
            count = (count + 1) / 2;
            Total_ += count;
        }
    }

    std::array<ui16, N> Counts_;
    ui32 Total_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
