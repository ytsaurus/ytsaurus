#include "columns.h"

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

enum EChange : ui32
{
    Replace,
    ReplaceRun,
    Insert,
    InsertRun,
    Erase,
    Resize,
};

ui32 ReferenceIndex(ui32 count, ui32 pos, ui32 index, ui32 drop)
{
    Y_ASSERT(count);
    return index < drop ? pos + index : std::min(pos, count - 1);
}

ui64 Magnitude(ui64 value, ui64 base, ui64 mask)
{
    return std::min((value - base) & mask, (base - value) & mask);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

template <size_t N>
template <class TStream>
ui64 TColumns::TNumberModel<N>::Code(TStream& stream, ui64 base, ui64 value, bool hasBase)
{
    constexpr ui32 Bits = (N - 1) * 4;
    constexpr ui64 Mask = Bits == 32 ? 0xffffffffu : ~ui64{0};
    if (Recent.Reuse(stream, value)) {
        return value;
    }

    const auto original = base;
    const bool hadBase = hasBase;
    if (hasBase) {
        ui64 difference = (value - base) & Mask;
        if (Differences.Reuse(stream, difference, 8)) {
            value = (base + difference) & Mask;
            Recent.Remember(value);
            return value;
        }
    }

    if (!Recent.Empty()) {
        const bool closer = std::bit_width(Magnitude(value, Recent.Last(), Mask)) + 4 <
            std::bit_width(Magnitude(value, hasBase ? base : 0, Mask));
        if (Previous.Symbol(stream, closer)) {
            base = Recent.Last();
            hasBase = true;
        }
    }

    constexpr ui32 FloatOne = 0x3f800000;
    if (Bits == 32 && !Monotone && Unit.Symbol(stream, value == FloatOne)) {
        Recent.Remember(FloatOne);
        return FloatOne;
    }

    const ui64 diff = Magnitude(value, base, Mask);
    const bool absolute = std::bit_width(value) + 1 < std::bit_width(diff);
    const bool relative = hasBase && base && !Absolute.Symbol(stream, absolute);
    const bool negative = relative && Negative.Symbol(stream, ((value - base) & Mask) > diff);
    const ui64 number = relative ? diff : value;
    const ui32 proposed = std::bit_width(number);
    ui32 width = Scale.Symbol(stream, proposed / 4) * 4;
    if (width < Bits) {
        width += Remainder[width / 4].Symbol(stream, proposed % 4);
    }
    ui64 result = 0;
    if (width) {
        const ui64 high = ui64{1} << (width - 1);
        ui32 zeros = 0;
        if (!Monotone && width >= 12 && Trailing.Symbol(stream, std::countr_zero(number) >= 8)) {
            zeros = 7 + LowZeros.Integer(stream, std::countr_zero(number) - 7);
            Require(zeros < width);
        }
        result = high | (stream.Bits((number & (high - 1)) >> zeros, width - 1 - zeros) << zeros);
    }
    if (relative) {
        result = (base + (negative ? -result : result)) & Mask;
    }
    if (hadBase) {
        Differences.Remember((result - original) & Mask);
    }
    Recent.Remember(result);
    return result;
}

template <class TStream>
ui64 TColumns::Number(TStream& stream, ui64 base, ui64 value, ui32 width, bool hasBase)
{
    if (width == 4) {
        // Fixed32 and float have the same wire type. Choose using the base alone.
        const ui32 high = (base >> 28) & 7;
        const bool floatLike = !hasBase || base == 0 || (high >= 2 && high <= 5);
        return (floatLike ? Float_ : Fixed32_).Code(stream, base, value, hasBase);
    }
    if (width) {
        return Fixed64_.Code(stream, base, value, hasBase);
    }
    return (base >> 32 ? Wide_ : Varint_).Code(stream, base, value, hasBase);
}

void TColumns::WriteNumber(TRangeWriter& out, ui64 base, ui64 value, ui32 width)
{
    Number(out, base, value, width, true);
}

void TColumns::ReadNumber(TRangeReader& in, TOutput& out, ui64 base, ui32 width)
{
    AppendNumber(out, Number(in, base, 0, width, true), width);
}

struct TColumns::TValues
{
    ui32 Count = 0;
    ui32 Width = 0;
    std::string_view Data;
    TStackVec<ui64, 64> Varints;

    ui64 operator[](ui32 index) const
    {
        Y_ASSERT(index < Count);
        return Width ? LoadFixed(Data.data() + index * Width, Width) : Varints[index];
    }

    bool Equal(ui32 src, const TValues& other, ui32 dst, ui32 count) const
    {
        if (Width) {
            return Data.substr(src * Width, count * Width) == other.Data.substr(dst * Width, count * Width);
        }
        return std::equal(Varints.begin() + src, Varints.begin() + src + count, other.Varints.begin() + dst);
    }
};

bool TColumns::Unpack(std::string_view bytes, ui32 width, TValues& values)
{
    values.Width = width;
    values.Data = bytes;
    if (width) {
        values.Count = bytes.size() / width;
        return bytes.size() % width == 0 && Budget.Take(values.Count);
    }
    TWireInput input(reinterpret_cast<const ui8*>(bytes.data()), bytes.size());
    while (input.CurrentPosition() < static_cast<int>(bytes.size())) {
        ui64 value;
        if (!Budget.Take() || !ReadCanonical(input, bytes, value)) {
            return false;
        }
        values.Varints.push_back(value);
    }
    values.Count = values.Varints.size();
    return true;
}

bool TColumns::Fits(const TValues& base, const TValues& value) const
{
    ui32 src = 0;
    ui32 dst = 0;
    for (const auto& change : Changes_) {
        if (dst + change.Skip + change.Add > value.Count ||
            !base.Equal(src, value, dst, change.Skip)) {
            return false;
        }
        src += change.Skip + change.Drop;
        dst += change.Skip + change.Add;
    }
    return base.Count - src == value.Count - dst && base.Equal(src, value, dst, base.Count - src);
}

void TColumns::Align(const TValues& base, const TValues& value, bool sorted)
{
    const ui32 n = base.Count;
    const ui32 m = value.Count;
    ui32 src = 0;
    ui32 dst = 0;
    while (src < n || dst < m) {
        ui32 skip = 0;
        while (src < n && dst < m && base[src] == value[dst]) {
            ++src;
            ++dst;
            ++skip;
        }
        if (src == n && dst == m) {
            break;
        }

        ui32 a = src;
        ui32 b = dst;
        while (a < n && b < m && base[a] != value[b]) {
            if (sorted) {
                if (base[a] < value[b]) {
                    ++a;
                } else {
                    ++b;
                }
                continue;
            }

            ui32 drop = 1;
            ui32 add = 1;
            // Zero and one recur too often to establish a shift on their own.
            for (ui32 k = 1; k <= (n > m ? 16u : 4u); ++k) {
                if (a + k < n && base[a + k] == value[b] && (value[b] > 1 || n - a - k == m - b)) {
                    drop = k;
                    add = 0;
                    break;
                }
                if (b + k < m && base[a] == value[b + k] && (base[a] > 1 || n - a == m - b - k)) {
                    drop = 0;
                    add = k;
                    break;
                }
                if (a + k < n && b + k < m && base[a + k] == value[b + k]) {
                    drop = add = k;
                    break;
                }
            }
            a += drop;
            b += add;
        }
        if (a == n || b == m) {
            a = n;
            b = m;
        }
        Changes_.push_back({skip, a - src, b - dst});
        src = a;
        dst = b;
    }
}

ui32 TColumns::AlignedCount() const
{
    ui32 total = 0;
    for (auto change : Changes_) {
        if (change.Drop != change.Add) {
            return 0;
        }
        total += change.Add;
    }
    return total;
}

// Given K changes among N positions, the probability of a hit at the
// next position is K/N. This codes each subset at a cost of log2(C(N,K)).
template <class TStream>
void TColumns::TransferPositions(TStream& stream, ui32 count)
{
    count = Count_.Position(stream, BaseCount_ - 1, count ? count - 1 : 0, 16) + 1;
    if constexpr (TStream::Reading) {
        Require(count <= BaseCount_ && Budget.Take(count));
    }

    ui32 remaining = BaseCount_;
    ui32 index = 0;
    ui32 run = 0;
    for (; count; --count) {
        ui32 skip = 0;
        if constexpr (!TStream::Reading) {
            if (!run) {
                const auto change = Changes_[index++];
                skip = change.Skip;
                run = change.Add;
            }
            --run;
        }

        if (count == 1) {
            skip = stream.Bounded(skip, remaining);
        } else if constexpr (TStream::Reading) {
            while (remaining - skip > count) {
                const ui32 n = remaining - skip;
                if (stream.Read(std::array<ui16, 2>{static_cast<ui16>(n - count), static_cast<ui16>(count)}, n)) {
                    break;
                }
                ++skip;
            }
        } else {
            for (ui32 i = 0; i < skip; ++i) {
                stream.Write(0, remaining - i - count, remaining - i);
            }
            if (remaining - skip > count) {
                stream.Write(remaining - skip - count, count, remaining - skip);
            }
        }

        if constexpr (TStream::Reading) {
            if (skip || Changes_.empty()) {
                Changes_.push_back({skip, 1, 1});
            } else {
                ++Changes_.back().Drop;
                ++Changes_.back().Add;
            }
        }
        remaining -= skip + 1;
    }
}

template <class TStream>
void TColumns::TransferLayout(TStream& stream, ui32 width)
{
    if (width && BaseCount_ >= 2 && BaseCount_ <= 64) {
        const ui32 count = AlignedCount();
        if (Aligned_.Symbol(stream, count != 0)) {
            TransferPositions(stream, count);
            return;
        }
    }

    auto& model = width ? FixedLayout_ : VarintLayout_;
    ui32 pos = 0;
    for (size_t i = 0;; ++i) {
        TChange change{};
        if constexpr (!TStream::Reading) {
            change = Changes_[i];
        }
        auto& [skip, drop, add] = change;
        if (pos < BaseCount_) {
            skip = model.Gap.Position(stream, BaseCount_ - pos, skip);
            Require(skip <= BaseCount_ - pos);
        }
        pos += skip;
        if (pos == BaseCount_) {
            add = Append_.Integer(stream, add - 1) + 1;
        } else {
            const auto proposed = drop == add ? (add == 1 ? Replace : ReplaceRun)
                : drop == 0                   ? (add == 1 ? Insert : InsertRun)
                : add == 0                    ? Erase
                                              : Resize;
            const auto kind = model.Shape.Symbol(stream, proposed, width ? 2 : 8);
            if (kind == Erase || kind == Resize) {
                drop = Delete.Integer(stream, drop - 1) + 1;
            }
            if (kind == ReplaceRun || kind == InsertRun) {
                add = model.Add.Integer(stream, add - 2, width ? 24 : 48) + 2;
            } else if (kind == Resize) {
                add = model.Add.Integer(stream, add - 1, width ? 24 : 48) + 1;
            } else if (kind != Erase) {
                add = 1;
            }
            if (kind == Replace || kind == ReplaceRun) {
                drop = add;
            }
        }
        if constexpr (TStream::Reading) {
            Require(drop <= BaseCount_ - pos && Budget.Take(add));
            Changes_.push_back(change);
        }
        pos += drop;
        if (pos == BaseCount_ || !model.More.Symbol(stream, i + 1 != Changes_.size())) {
            break;
        }
    }
}

bool TColumns::WriteArray(TRangeWriter& out, std::string_view base, std::string_view value, ui32 width)
{
    TValues before;
    TValues after;
    if (!Unpack(base, width, before) || !Unpack(value, width, after)) {
        return false;
    }
    if (before.Count == 1 && Single_.Symbol(out, after.Count == 1)) {
        WriteNumber(out, before[0], after[0], width);
        return true;
    }

    const bool shared = !Changes_.empty() && BaseCount_ == before.Count && Shared_.Symbol(out, Fits(before, after));
    if (!shared) {
        BaseCount_ = before.Count;
        Changes_.clear();
        const bool sorted = !width && before.Count > 1 && after.Count > 1 &&
            std::is_sorted(before.Varints.begin(), before.Varints.end()) && std::is_sorted(after.Varints.begin(), after.Varints.end());
        Align(before, after, sorted);
        if (Changes_.empty()) {
            return false;
        }
        TransferLayout(out, width);
    }

    ui32 src = 0;
    ui32 dst = 0;
    for (const auto& change : Changes_) {
        src += change.Skip;
        dst += change.Skip;
        for (ui32 i = 0; i < change.Add; ++i) {
            const auto ref = before.Count ? before[ReferenceIndex(before.Count, src, i, change.Drop)] : 0;
            Number(out, ref, after[dst + i], width, before.Count != 0);
        }
        src += change.Drop;
        dst += change.Add;
    }
    return true;
}

void TColumns::ReadArray(TRangeReader& in, TOutput& out, std::string_view base, ui32 width)
{
    TStackVec<ui32, 64> ends;
    ui32 count;
    if (width) {
        count = base.size() / width;
        Require(base.size() % width == 0 && Budget.Take(count));
    } else {
        auto input = base;
        while (!input.empty()) {
            Require(Budget.Take() && SkipNumber(input));
            ends.push_back(base.size() - input.size());
        }
        count = ends.size();
    }

    const auto offset = [&] (ui32 i) -> ui32 {
        return width ? i * width : i ? ends[i - 1]
                                     : 0;
    };
    const auto at = [&] (ui32 i) -> ui64 {
        const ui32 start = offset(i);
        return width ? LoadFixed(base.data() + start, width) : LoadVarint(base.substr(start, ends[i] - start));
    };
    if (count == 1 && Single_.Symbol(in)) {
        ReadNumber(in, out, at(0), width);
        return;
    }

    const bool shared = !Changes_.empty() && BaseCount_ == count && Shared_.Symbol(in);
    if (!shared) {
        BaseCount_ = count;
        Changes_.clear();
        TransferLayout(in, width);
    }

    ui32 src = 0;
    for (const auto& change : Changes_) {
        if (shared) {
            Require(Budget.Take(change.Add));
        }
        const auto start = offset(src);
        src += change.Skip;
        out.Append(base.substr(start, offset(src) - start));
        for (ui32 i = 0; i < change.Add; ++i) {
            const auto ref = count ? at(ReferenceIndex(count, src, i, change.Drop)) : 0;
            AppendNumber(out, Number(in, ref, 0, width, count != 0), width);
        }
        src += change.Drop;
    }
    out.Append(base.substr(offset(src)));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
