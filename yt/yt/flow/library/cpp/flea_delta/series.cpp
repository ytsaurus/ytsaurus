#include "bits.h"
#include "match.h"
#include "wire.h"

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TSeriesCache
{
    ui32 Source = 0;
    ui32 Target = 0;
};

struct TScale
{
    struct TFactor
    {
        i32 Delta = 0;
        i32 Denominator = 1;
    };

    TFactor Last;
    TFactor Previous;
};

template <class TStream>
Y_FORCE_INLINE ui32 TransferPoint(TStream& s, TSeriesCache* cache, TScale& scale, ui32 old, ui32 value)
{
    auto& e = cache[(old * 0x9e3779b9u) >> 24];
    if (e.Source == old && s.Bits(value == e.Target, 1)) {
        return e.Target;
    }
    // Try the last two relative changes of 23-bit significands. Arbitrary
    // words use the same integer arithmetic and can always use a raw delta.
    const i64 mantissa = (1 << 23) | (old & ((1 << 23) - 1));
    const auto predict = [&] (TScale::TFactor factor) -> ui32 {
        const auto scaleFactor = (static_cast<i64>(factor.Delta) * (1 << 27)) / factor.Denominator;
        return old + static_cast<ui32>((mantissa * scaleFactor + (1 << 26)) >> 27);
    };
    ui32 code;
    if constexpr (TStream::Reading) {
        const auto payload = s.Look();
        code = payload & 31;
        if (code >= 30) {
            value = predict(code == 30 ? scale.Last : scale.Previous) + ((payload >> 5) & 3) - 2;
            s.Advance(7);
        } else {
            const ui32 width = code == 29 ? 29 + ((payload >> 5) & 3) : code;
            const auto header = code == 29 ? 7 : 5;
            Require(width < 32);
            const ui32 high = 1u << width;
            const ui32 bits = high | ((payload >> header) & (high - 1));
            s.Advance(header + width);
            value = old + ((bits >> 1) ^ (0u - (bits & 1)));
        }
    } else {
        const ui32 diff = value - old;
        const ui32 zig = (diff << 1) ^ (0u - (diff >> 31));
        const ui32 width = std::bit_width(zig | 1u) - 1;
        code = std::min(width, 29u);
        ui32 residual = 0;
        if (width >= 4) {
            residual = value - predict(scale.Last) + 2;
            if (residual < 4) {
                code = 30;
            } else {
                residual = value - predict(scale.Previous) + 2;
                if (residual < 4) {
                    code = 31;
                }
            }
        }
        s.Put(code, 5);
        if (code >= 30) {
            s.Put(residual, 2);
        } else {
            if (code == 29) {
                s.Put(width - 29, 2);
            }
            s.Put(zig & ((1u << width) - 1), width);
        }
    }
    if (code >= 4 && code <= 22) {
        scale.Previous = scale.Last;
        scale.Last = {static_cast<i32>(value - old), static_cast<i32>(mantissa)};
    }
    e = {old, value};
    return value;
}

struct TGaps
{
    ui32 Last = 0;
    bool Zero = true;

    template <class TStream>
    Y_FORCE_INLINE ui32 Transfer(TStream& s, ui32 gap)
    {
        if (s.Bits(gap == (Zero ? 0u : Last), 1)) {
            return Zero ? 0 : Last;
        }
        if (s.Bits(gap == (Zero ? Last : 0u), 1)) {
            Zero = !Zero;
            return Zero ? 0 : Last;
        }
        Zero = false;
        Last = s.Number(gap, 5);
        return Last;
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::string EncodeSeries(std::string_view base, std::string_view value)
{
    Y_ASSERT(base.size() == value.size());
    TSeriesCache cache[256];
    TScale scale;
    TBitWriter s(static_cast<ui8>(EMode::Structured));
    s.Put(SeriesMarker, 8);
    ui32 pos = 0;
    ui32 count = 0;
    TGaps gaps;
    ui32 regular = 0;
    ui32 repeats = 0;
    ui32 wide = 0;
    ui32 spacing = 0;
    ui32 adjacent = 0;
    // Equal lengths do not rule out insertions followed by deletions.
    // Stop early on dense changes or when the first edits have no pattern.
    while (pos < base.size()) {
        const auto gap = CommonPrefix(base.substr(pos), value.substr(pos));
        pos += gap;
        if (pos == base.size()) {
            break;
        }
        if (base.size() - pos < 4 || count == MaxEdits) {
            return {};
        }
        const ui32 old = LittleToHost(ReadUnaligned<ui32>(base.data() + pos));
        const ui32 word = LittleToHost(ReadUnaligned<ui32>(value.data() + pos));
        pos += 4;
        ui32 run = 1;
        while (pos + 4 <= base.size() && LittleToHost(ReadUnaligned<ui32>(base.data() + pos)) == old &&
            LittleToHost(ReadUnaligned<ui32>(value.data() + pos)) == word)
        {
            ++run;
            pos += 4;
        }
        // Cap individual gaps so a long unchanged prefix cannot mask a dense shift.
        spacing += std::min(gap, 16u);
        regular += (gap && gap == gaps.Last);
        repeats += run - 1;
        ++count;
        wide += (old ^ word) >= (1u << 24);
        adjacent = gap ? 0 : adjacent + 1;
        if ((adjacent >= 16 && wide > count / 4) || (count == 48 && regular < 8 && repeats < 8)) {
            return {};
        }
        gaps.Transfer(s, gap);
        TransferPoint(s, cache, scale, old, word);
        s.Put(run > 1, 1);
        if (run > 1) {
            s.Number(run - 2, 4);
        }
    }
    const bool repeated = repeats >= 32 && repeats * 5 >= count;
    const bool strided = regular >= 64 && regular * 2 >= count && spacing >= 4 * count && wide * 16 <= count;
    if ((!repeated && !strided) || wide * 5 > count || count * 16 > base.size()) {
        return {};
    }
    auto data = std::move(s).Finish();
    ui8 header[5];
    const auto* end = TWireOutput::WriteVarint32ToArray(count, header);
    data.insert(2, reinterpret_cast<const char*>(header), end - header);
    return data;
}

void DecodeSeries(std::string_view base, std::string_view padded, TOutput& out)
{
    TBitReader s(padded);
    TSeriesCache cache[256];
    TScale scale;
    const auto points = s.ReadLong();
    Require(points && points <= MaxEdits && points <= base.size() / 4 && points <= s.BitsLeft() / 3);
    out.ValidateSpace(base.size());
    out.Reserve(base.size());
    auto* dst = out.Extend(base.size());
    std::memcpy(dst, base.data(), base.size());
    TGaps gaps;
    ui32 pos = 0;
    for (ui32 count = 0; count < points; ++count) {
        const auto gap = gaps.Transfer(s, 0);
        Require(gap <= base.size() - pos);
        pos += gap;
        Require(base.size() - pos >= 4);
        const auto old = LittleToHost(ReadUnaligned<ui32>(base.data() + pos));
        const auto word = TransferPoint(s, cache, scale, old, 0);
        const auto run = s.Get(1) ? 2 + s.Number(0, 4) : 1;
        Require(run <= (base.size() - pos) / 4);
        for (ui32 i = 0; i < run; ++i) {
            WriteUnaligned<ui32>(dst + pos, HostToLittle(word));
            pos += 4;
        }
    }
    s.Finish();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
