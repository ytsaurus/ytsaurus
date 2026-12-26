#include "bits.h"
#include "fields.h"
#include "match.h"

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 MaxRows = 512;
constexpr ui32 MaxColumns = 8;
constexpr ui32 MaxPath = 5;

Y_FORCE_INLINE bool ReadArray(std::string_view& wire, ui32& tag, std::string_view& payload)
{
    if (wire.size() < 2 || (wire.front() & 7) != 2) {
        return false;
    }
    ui32 size;
    if (static_cast<ui8>(wire[0]) < 128 && static_cast<ui8>(wire[1]) < 128) {
        tag = wire[0];
        size = wire[1];
        wire.remove_prefix(2);
    } else if (!ReadPrefix(wire, tag) || !ReadPrefix(wire, size)) {
        return false;
    }
    if (tag < 8 || size > wire.size()) {
        return false;
    }
    payload = wire.substr(0, size);
    wire.remove_prefix(size);
    return true;
}

struct TColumn
{
    ui32 Tags[MaxPath]{};
    ui32 Depth = 0;
    ui32 Width = 0;
    std::string_view Data;

    bool Parse(std::string_view& wire, ui32 count)
    {
        std::string_view data;
        if (!ReadArray(wire, Tags[0], data) || data.size() < count * 4 || data.size() > count * 8 + 7 * (MaxPath - 1)) {
            return false;
        }
        Depth = 0;
        for (ui32 k = 1;; ++k) {
            if (data.size() == count * 4 || data.size() == count * 8) {
                Data = data;
                Width = data.size() == count * 4 ? 4 : 8;
                Depth = k;
                if (Width == 4) {
                    break;
                }
            }
            if (k == MaxPath || data.size() < 4 * count + 2) {
                break;
            }
            std::string_view next;
            if (!ReadArray(data, Tags[k], next) || !data.empty()) {
                break;
            }
            data = next;
        }
        return Depth != 0;
    }

    void Write(TOutput& out, std::string_view data) const
    {
        ui32 size = data.size();
        ui32 lengths[MaxPath];
        for (auto k = Depth; k; --k) {
            lengths[k - 1] = size;
            size += TWireOutput::VarintSize32(Tags[k - 1]) + TWireOutput::VarintSize32(size);
        }
        auto* dst = reinterpret_cast<ui8*>(out.Extend(size));
        for (ui32 k = 0; k < Depth; ++k) {
            dst = TWireOutput::WriteVarint32ToArray(Tags[k], dst);
            dst = TWireOutput::WriteVarint32ToArray(lengths[k], dst);
        }
        std::memcpy(dst, data.data(), data.size());
    }

    template <bool Paired>
    ui32 GetWidth() const
    {
        return Paired ? 4 : Width;
    }

    template <bool Paired = false>
    ui64 At(ui32 row) const
    {
        const auto width = GetWidth<Paired>();
        return LoadFixed(Data.data() + width * row, width);
    }
};

// A length-delimited field holds a key vector followed by parallel fixed-width
// columns. Preserve the bytes on both sides, including unrecognized fields.
struct TTable
{
    std::string_view Prefix;
    std::string_view Suffix;
    ui32 KeyTag = 0;
    std::string_view Keys;
    ui32 Rows = 0;
    TColumn Columns[MaxColumns];
    ui32 Size = 0;

    template <bool Padded = false>
    bool CountKeys(std::string_view bytes)
    {
        if (bytes.empty() || bytes.size() > MaxRows * 10 || (bytes.back() & 0x80)) {
            return false;
        }
        Keys = bytes;
        Rows = 0;
        while (bytes.size() >= sizeof(ui64)) {
            Rows += std::popcount(~ReadUnaligned<ui64>(bytes.data()) & 0x8080808080808080ull);
            bytes.remove_prefix(sizeof(ui64));
        }
        if constexpr (Padded) {
            // The following columns supply at least twelve readable bytes.
            const auto endings = ~LittleToHost(ReadUnaligned<ui64>(bytes.data())) & 0x8080808080808080ull;
            Rows += std::popcount(endings & ((ui64{1} << (8 * bytes.size())) - 1));
        } else {
            for (ui8 byte : bytes) {
                Rows += byte < 128;
            }
        }
        return Rows && Rows <= MaxRows;
    }

    bool GetKeys(TStackVec<ui64, 32>& index) const
    {
        auto bytes = Keys;
        TWireInput input(reinterpret_cast<const ui8*>(bytes.data()), bytes.size());
        while (input.CurrentPosition() < std::ssize(bytes)) {
            ui64 key;
            if (index.size() >= MaxRows || !ReadCanonical(input, bytes, key) || (!index.empty() && key <= index.back())) {
                return false;
            }
            index.push_back(key);
        }
        return index.size() == Rows;
    }

    // Two equal columns with short length-delimited wrappers.
    bool ParsePair(std::string_view wire)
    {
        const ui32 size = wire.size() / 2;
        const ui32 bytes = Rows * 4;
        const ui32 header = size - bytes;
        if (size > 129 || (wire.size() & 3) || header < 2 || header > MaxPath * 2) {
            return false;
        }
        const auto* a = reinterpret_cast<const ui8*>(wire.data());
        const auto* b = a + size;
        for (ui32 k = 0; k < header; k += 2) {
            const ui32 length = size - k - 2;
            if ((a[k] & 0x87) != 2 || a[k] < 8 || a[k + 1] != length ||
                (b[k] & 0x87) != 2 || b[k] < 8 || b[k + 1] != length) {
                return false;
            }
            Columns[0].Tags[k / 2] = a[k];
            Columns[1].Tags[k / 2] = b[k];
        }
        Size = 2;
        for (ui32 c = 0; c < 2; ++c) {
            Columns[c].Depth = header / 2;
            Columns[c].Width = 4;
            Columns[c].Data = wire.substr(c * size + header, bytes);
        }
        return true;
    }

    bool Parse(std::string_view wire)
    {
        if (wire.size() < 15 || wire.size() > 32768) {
            return false;
        }
        auto tail = wire;
        TField key{};
        for (ui32 probe = 0; probe < 8 && ReadWireField(tail, key); ++probe) {
            if (key.Kind() != 2 || tail.size() < 12 || !CountKeys<true>(key.Payload())) {
                continue;
            }
            if (tail.size() < 8 * Rows + 4) {
                continue;
            }
            if (ParsePair(tail)) {
                Prefix = wire.substr(0, key.Data - wire.data());
                Suffix = {};
                KeyTag = key.Tag;
                return true;
            }
            auto remaining = tail;
            Size = 0;
            while (Size < MaxColumns && !remaining.empty()) {
                auto trial = remaining;
                if (!Columns[Size].Parse(trial, Rows)) {
                    break;
                }
                remaining = trial;
                ++Size;
            }
            if (Size >= 2) {
                Prefix = wire.substr(0, key.Data - wire.data());
                Suffix = remaining;
                KeyTag = key.Tag;
                return true;
            }
        }
        return false;
    }

    ui32 GetCellCount(ui32 rows) const
    {
        return rows * (Size + 1);
    }

    bool IsPair() const
    {
        return Size == 2 && Columns[0].Width == 4 && Columns[1].Width == 4;
    }

    std::optional<ui32> FindSingleRow(const TTable& value) const
    {
        if (Keys != value.Keys) {
            return std::nullopt;
        }
        const auto first = Columns[0].Data;
        const auto second = Columns[1].Data;
        const auto newFirst = value.Columns[0].Data;
        const auto newSecond = value.Columns[1].Data;
        ui32 row = 0;
        if (Rows > 1) {
            row = CommonPrefix(first, newFirst) / 4;
            if (row == Rows ||
                first.substr(4 * (row + 1)) != newFirst.substr(4 * (row + 1)) ||
                second.substr(0, 4 * row) != newSecond.substr(0, 4 * row) ||
                second.substr(4 * (row + 1)) != newSecond.substr(4 * (row + 1)))
            {
                return std::nullopt;
            }
        }
        if (Columns[0].At<true>(row) == value.Columns[0].At<true>(row) ||
            Columns[1].At<true>(row) == value.Columns[1].At<true>(row))
        {
            return std::nullopt;
        }
        return row;
    }

    bool SameShape(const TTable& other) const
    {
        if (KeyTag != other.KeyTag || Size != other.Size || Suffix != other.Suffix) {
            return false;
        }
        for (ui32 c = 0; c < Size; ++c) {
            const auto& a = Columns[c];
            const auto& b = other.Columns[c];
            if (a.Width != b.Width || a.Depth != b.Depth ||
                !std::equal(a.Tags, a.Tags + a.Depth, b.Tags)) {
                return false;
            }
        }
        return true;
    }

    bool ReadLike(const TTable& base, std::string_view wire)
    {
        if (!wire.starts_with(base.Prefix)) {
            return false;
        }
        wire.remove_prefix(base.Prefix.size());
        TField key{};
        if (!ReadWireField(wire, key) || key.Tag != base.KeyTag) {
            return false;
        }
        Keys = key.Payload();
        if (Keys == base.Keys) {
            Rows = base.Rows;
        } else if (!CountKeys(Keys)) {
            return false;
        }
        for (ui32 c = 0; c < base.Size; ++c) {
            const auto& pattern = base.Columns[c];
            std::string_view span;
            for (ui32 k = 0; k < pattern.Depth; ++k) {
                ui32 tag;
                std::string_view part;
                if (!ReadArray(k ? span : wire, tag, part) || tag != pattern.Tags[k] || (k && !span.empty())) {
                    return false;
                }
                span = part;
            }
            if (span.size() != Rows * pattern.Width) {
                return false;
            }
            Columns[c].Data = span;
            Columns[c].Width = pattern.Width;
        }
        return wire == base.Suffix;
    }
};

// Both directions maintain the same move-to-front lists across all tables
// in the frame. A 64-bit column uses two consecutive 32-bit edits.
struct TArrayEdits
{
    TBuffer Scratch;

    struct TWords
    {
        ui32 Data[8]{};
        ui32 Count = 0;
    };

    TWords Words[MaxColumns];
    ui64 Keys[16]{};
    ui32 NumKeys = 0;

    template <class TStream, class T, size_t N>
    static bool Reuse(TStream& s, T (&cache)[N], ui32& size, T& value)
    {
        if (size) {
            ui32 dist = 0;
            if constexpr (!TStream::Reading) {
                while (dist < size && cache[dist] != value) {
                    ++dist;
                }
            }
            if (s.Bits(dist < size, 1)) {
                if (size > 1 && s.Bits(dist > 0, 1)) {
                    dist = 1 + s.Bits(dist - 1, std::bit_width(size - 2));
                    Require(dist < size);
                    value = cache[dist];
                    std::memmove(cache + 1, cache, dist * sizeof(T));
                    cache[0] = value;
                } else {
                    value = cache[0];
                }
                return true;
            }
        }
        return false;
    }

    template <class T, size_t N>
    static void Push(T (&cache)[N], ui32& size, T value)
    {
        std::memmove(cache + 1, cache, (N - 1) * sizeof(T));
        cache[0] = value;
        size = std::min<ui32>(size + 1, N);
    }

    template <class TStream>
    ui32 Part(TStream& s, ui32 col, ui32 base, ui32 word)
    {
        auto& table = Words[col];
        if (Reuse(s, table.Data, table.Count, word)) {
            return word;
        }
        if (table.Count && (!base || (base ^ table.Data[0]) < (1u << 22))) {
            base = table.Data[0];
        }
        const ui32 diff = word - base;
        const ui32 zig = (diff << 1) ^ (0u - (diff >> 31));
        const ui32 bitsRequired = std::bit_width(zig | 1u);
        const ui32 width = s.Bits(bitsRequired >= 18 && bitsRequired <= 25, 1)
            ? 18 + s.Bits(bitsRequired - 18, 3)
            : 1 + s.Bits(bitsRequired - 1, 5);
        const ui32 lead = 1u << (width - 1);
        const ui32 bits = width == 1 ? s.Bits(zig, 1) : lead | s.Bits(zig & (lead - 1), width - 1);
        word = base + ((bits >> 1) ^ (0u - (bits & 1)));
        Push(table.Data, table.Count, word);
        return word;
    }

    template <class TStream>
    ui64 Word(TStream& s, ui32 col, ui32 width, ui64 base, ui64 value)
    {
        const auto lo = Part(s, col, base, value);
        return width == 4 ? lo : lo | (static_cast<ui64>(Part(s, col, base >> 32, value >> 32)) << 32);
    }

    template <class TStream>
    ui64 Key(TStream& s, ui64 value)
    {
        if (!Reuse(s, Keys, NumKeys, value)) {
            const ui32 width = 1 + s.Bits((std::bit_width(value | 1ULL) - 1) / 8, 3);
            const auto low = s.Bits(static_cast<ui32>(value), std::min(4u, width) * 8);
            value = width <= 4 ? low : (static_cast<ui64>(s.Bits(value >> 32, (width - 4) * 8)) << 32) | low;
            Push(Keys, NumKeys, value);
        }
        return value;
    }
};

enum EArrayAction : ui32
{
    FullRow,
    PartialRow,
    EraseRow,
    AddRow,
};

// For unchanged keys, patch a copy in place. Otherwise merge the sorted keys
// and rebuild the columns in scratch storage while writing the key vector.
template <bool Paired, class TStream>
Y_NO_INLINE bool TransferColumns(TStream& s, TArrayEdits& codec, const TTable& base,
    const TTable* value, TOutput* out, const TField& field, TWorkBudget& budget)
{
    constexpr bool Reading = TStream::Reading;
    const ui32 columns = Paired ? 2 : base.Size;
    const ui32 n = base.Rows;
    const ui32 m = value ? value->Rows : 0;
    const ui32 all = (1u << columns) - 1;
    if (!budget.Take(base.GetCellCount(n + m))) {
        return false;
    }

    // A zero bit replaces the entire edit list with a row index and two words.
    if constexpr (Reading) {
        if (Paired && !s.Get(1)) {
            const auto row = s.Get(std::bit_width(n - 1));
            Require(row < n);
            auto* dst = out->Extend(field.Size);
            std::memcpy(dst, field.Data, field.Size);
            for (ui32 k = 0; k < 2; ++k) {
                const auto& col = base.Columns[k];
                const auto word = codec.Part(s, k, col.At<true>(row), 0);
                WriteUnaligned<ui32>(dst + (col.Data.data() - field.Data) + 4 * row, HostToLittle(word));
            }
            return true;
        }
    } else if (base.IsPair()) {
        if (auto row = base.FindSingleRow(*value)) {
            s.Put(*row << 1, 1 + std::bit_width(n - 1));
            for (ui32 k = 0; k < 2; ++k) {
                codec.Part(s, k, base.Columns[k].At<true>(*row), value->Columns[k].At<true>(*row));
            }
            return true;
        }
        s.Put(1, 1);
    }

    const bool shifts = s.Bits(value && base.Keys != value->Keys, 1);
    TStackVec<ui64, 32> oldKeys;
    TStackVec<ui64, 32> newKeys;
    if constexpr (!Reading) {
        if (shifts && (!base.GetKeys(oldKeys) || !value->GetKeys(newKeys))) {
            return false;
        }
    }
    char* direct = nullptr;
    char* scratch = nullptr;
    ui32 offsets[MaxColumns]{};
    ui32 stride = 0;
    auto keys = base.Keys;
    size_t fieldLength = 0;
    size_t keysLength = 0;
    if constexpr (Reading) {
        if (shifts) {
            AppendNumber(*out, field.Tag, 0);
            fieldLength = out->BeginLength();
            out->Append(base.Prefix);
            AppendNumber(*out, base.KeyTag, 0);
            keysLength = out->BeginLength();
            for (ui32 k = 0; k < columns; ++k) {
                offsets[k] = stride * MaxRows;
                stride += base.Columns[k].GetWidth<Paired>();
            }
            codec.Scratch.Resize(stride * MaxRows);
            scratch = codec.Scratch.Data();
        } else {
            direct = out->Extend(field.Size);
            std::memcpy(direct, field.Data, field.Size);
        }
    }

    auto takeKeys = [&] (ui32 count, bool keep) {
        auto start = keys;
        for (ui32 k = 0; k < count; ++k) {
            Require(SkipNumber(keys));
        }
        if (keep) {
            out->Append(start.substr(0, start.size() - keys.size()));
        }
    };

    ui32 i = 0;
    ui32 j = 0;
    auto copy = [&] (ui32 count) {
        Require(count <= n - i && count <= MaxRows - j);
        if constexpr (Reading) {
            if (shifts && count) {
                takeKeys(count, true);
                for (ui32 k = 0; k < columns; ++k) {
                    const auto& col = base.Columns[k];
                    std::memcpy(scratch + offsets[k] + j * col.GetWidth<Paired>(),
                        col.Data.data() + i * col.GetWidth<Paired>(),
                        count * col.GetWidth<Paired>());
                }
            }
        }
        i += count;
        j += count;
    };

    bool first = true;
    while (shifts || i < n) {
        ui32 skip = 0;
        ui32 op = FullRow;
        ui32 mask = all;
        bool more = false;
        if constexpr (!Reading) {
            while (i + skip < n || j + skip < m) {
                const auto a = i + skip;
                const auto b = j + skip;
                more = true;
                if (b == m || (shifts && a < n && oldKeys[a] < newKeys[b])) {
                    op = EraseRow;
                    break;
                }
                if (a == n || (shifts && newKeys[b] < oldKeys[a])) {
                    op = AddRow;
                    break;
                }
                mask = 0;
                for (ui32 k = 0; k < columns; ++k) {
                    mask |= static_cast<ui32>(base.Columns[k].At<Paired>(a) != value->Columns[k].At<Paired>(b)) << k;
                }
                if (mask) {
                    op = mask == all ? FullRow : PartialRow;
                    break;
                }
                more = false;
                ++skip;
            }
        }
        if (!first) {
            more = s.Bits(more, 1);
            if (!more) {
                break;
            }
        } else if constexpr (!Reading) {
            Require(more);
        }
        first = false;
        const ui32 limit = n - i - !shifts;
        if constexpr (Reading) {
            const auto width = std::bit_width(limit);
            const auto code = s.Get(width + 1 + shifts);
            skip = code & ((1u << width) - 1);
            op = code >> width;
        } else {
            skip = s.Bits(skip, std::bit_width(limit));
            op = s.Bits(op, shifts ? 2 : 1);
        }
        Require(skip <= limit);
        copy(skip);
        if (op == EraseRow) {
            ui32 extra = 0;
            if constexpr (!Reading) {
                while (i + extra + 1 < n && (j == m || oldKeys[i + extra + 1] < newKeys[j])) {
                    ++extra;
                }
            }
            extra = s.Number(extra, 2);
            Require(extra < n - i);
            if constexpr (Reading) {
                takeKeys(extra + 1, false);
            }
            i += extra + 1;
            continue;
        }
        const bool insert = op == AddRow;
        Require(j < MaxRows && (insert || i < n));
        if (op == PartialRow) {
            mask = columns == 2 ? 1 + s.Bits(mask - 1, 1) : s.Bits(mask, columns);
            Require(mask && mask < all);
        } else {
            mask = all;
        }
        if (insert) {
            const ui64 key = codec.Key(s, value ? newKeys[j] : 0);
            if constexpr (Reading) {
                Require(budget.Take(base.GetCellCount(1)));
                AppendNumber(*out, key, 0);
            }
        } else if constexpr (Reading) {
            if (shifts) {
                takeKeys(1, true);
            }
        }
        for (ui32 k = 0; k < columns; ++k) {
            const auto& col = base.Columns[k];
            const bool edit = (mask >> k) & 1;
            if (!edit && !shifts) {
                continue;
            }
            const auto old = insert ? 0 : col.At<Paired>(i);
            const auto next = value ? value->Columns[k].At<Paired>(j) : 0;
            const auto word = edit ? codec.Word(s, k, col.GetWidth<Paired>(), old, next) : old;
            if constexpr (Reading) {
                auto* dst = shifts ? scratch + offsets[k] : direct + (col.Data.data() - field.Data);
                if (col.GetWidth<Paired>() == 4) {
                    WriteUnaligned<ui32>(dst + 4 * j, HostToLittle(static_cast<ui32>(word)));
                } else {
                    WriteUnaligned<ui64>(dst + 8 * j, HostToLittle(word));
                }
            }
        }
        i += !insert;
        ++j;
    }
    if constexpr (Reading) {
        if (shifts) {
            copy(n - i);
            Require(keys.empty() && j);
            out->EndLength(keysLength);
            for (ui32 k = 0; k < columns; ++k) {
                const auto& col = base.Columns[k];
                col.Write(*out, {scratch + offsets[k], j * col.GetWidth<Paired>()});
            }
            out->Append(base.Suffix);
            out->EndLength(fieldLength);
        }
    }
    return true;
}

// Keep the new array layout disjoint from the previous command range.
constexpr ui32 ArrayMarker = 0x80;
constexpr ui32 LongSkip = 8;

enum EArrayCommand : ui32
{
    Change,
    MoveCopy,
    MoveUpdate,
    Span,
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::string EncodeArrays(std::string_view base, std::string_view value, ui32 probes)
{
    // Look for an array layout before building either field index. Only the
    // first two candidates in each repeated group need a full inspection.
    TTable pattern;
    ui32 sample = 0;
    auto input = base;
    TField probe{};
    ui32 attempts = 0;
    ui32 count = 0;
    ui32 lastTag = 0;
    for (; sample < 4096 && ReadWireField(input, probe); ++sample) {
        const bool repeat = probe.Tag == lastTag;
        lastTag = probe.Tag;
        if (sample >= 8 && !attempts) {
            return {};
        }
        if (!repeat) {
            count = 0;
        }
        if (probe.Kind() != 2 || probe.Payload().size() < 15) {
            continue;
        }
        if (!repeat && (sample || !input.empty())) {
            auto next = input;
            ui32 tag;
            if (!ReadPrefix(next, tag) || tag != probe.Tag) {
                continue;
            }
        }
        if (count++ >= 2) {
            continue;
        }
        if (attempts++ >= 12) {
            return {};
        }
        if (pattern.Parse(probe.Payload())) {
            break;
        }
    }
    if (pattern.Size < 2) {
        return {};
    }
    const auto group = probe.Tag;
    TFields before;
    TFields after;
    TWorkBudget budget;
    if (!Split(base, before, budget) || !Split(value, after, budget)) {
        return {};
    }
    TBitWriter s(static_cast<ui8>(EMode::Structured));
    TArrayEdits edits;
    TTail tail;
    ui32 src = 0;
    ui32 dst = 0;
    bool used = false;
    ui32 gap = 0;
    bool first = true;
    bool havePattern = false;
    auto header = [&] (ui32 type) {
        const auto jump = [&] {
            auto end = src == before.size() ? base.data() + base.size() : before[src].Data;
            return static_cast<ui32>(end - before[src - gap].Data);
        };
        // A short skip counts fields. A longer skip copies the entire byte span.
        if (first) {
            s.Put(ArrayMarker | (std::min(gap, LongSkip) << 2) | type, 8);
            first = false;
        } else {
            s.Put(1, 1);
            s.Put(gap != 0, 1);
            if (gap) {
                s.Put(std::min(gap, LongSkip) - 1, 3);
            }
            s.Put(type != Change, 1);
            if (type != Change) {
                s.Put(type, 2);
            }
        }
        if (gap >= LongSkip) {
            s.Number(jump(), 12);
        }
        gap = 0;
    };
    auto span = [&] (ui32 oldCount, ui32 newCount) {
        header(Span);
        s.Number(oldCount, 3);
        s.Put(newCount != 0, 1);
        if (!newCount) {
            src += oldCount;
            return true;
        }
        TTable added;
        TStackVec<ui64, 32> keys;
        const auto& field = after[dst];
        const bool insert = field.Tag == group && newCount == 1 && added.Parse(field.Payload()) &&
            added.Prefix.size() <= 32 && pattern.SameShape(added) && added.GetKeys(keys);
        s.Put(insert, 1);
        if (insert) {
            if (!budget.Take(before[sample].Size + pattern.GetCellCount(added.Rows))) {
                return false;
            }
            if (!havePattern) {
                s.WriteLong(before[sample].Data - base.data());
                havePattern = true;
            }
            s.Number(added.Prefix.size(), 3);
            for (ui8 byte : added.Prefix) {
                s.Put(byte, 8);
            }
            s.Number(added.Rows - 1, 2);
            for (ui32 i = 0; i < added.Rows; ++i) {
                edits.Key(s, keys[i]);
            }
            for (ui32 k = 0; k < added.Size; ++k) {
                const auto& col = added.Columns[k];
                for (ui32 i = 0; i < added.Rows; ++i) {
                    edits.Word(s, k, col.Width, 0, col.At(i));
                }
            }
            used = true;
            src += oldCount;
            ++dst;
            return true;
        }
        const auto old = GetWireRange(before, src, src + oldCount);
        const auto next = GetWireRange(after, dst, dst + newCount);
        auto data = old.empty() ? std::string{} : EncodeQuick(old, next, probes);
        const bool raw = data.empty() || data.size() >= next.size();
        const std::string_view bytes = raw ? next : std::string_view(data);
        if (raw && bytes.size() > 96) {
            return false;
        }
        s.Put(raw, 1);
        s.WriteLong(bytes.size());
        for (ui8 byte : bytes) {
            s.Put(byte, 8);
        }
        src += oldCount;
        dst += newCount;
        return true;
    };
    TTable table;
    TTable fresh;
    while (src < before.size() || dst < after.size()) {
        if (!budget.Take()) {
            return {};
        }
        if (src < before.size() && dst < after.size() && before[src].Wire() == after[dst].Wire()) {
            ++src;
            ++dst;
            ++gap;
            continue;
        }
        if (src < before.size() && dst < after.size() && before[src].Tag == after[dst].Tag) {
            const auto tag = before[src].Tag;
            if (tag != group) {
                ui32 a = src + 1;
                ui32 b = dst + 1;
                while (a < before.size() && before[a].Tag == tag) {
                    ++a;
                }
                while (b < after.size() && after[b].Tag == tag) {
                    ++b;
                }
                if (!span(a - src, b - dst)) {
                    return {};
                }
                continue;
            }
        }
        tail.Update(before, src);
        const auto [act, count] = Choose(before, after, src, dst, tail.End, /*matchByKey*/ true);
        if (act != Update && act != TakeFromTail) {
            if (act == Remove) {
                span(count, 0);
            } else if (after[dst].Tag == group && count <= 16) {
                for (ui32 i = 0; i < count; ++i) {
                    if (!span(0, 1)) {
                        return {};
                    }
                }
            } else if (!span(0, count)) {
                return {};
            }
            continue;
        }
        ui32 from = src;
        if (act == TakeFromTail) {
            tail.End -= count + 1;
            from = tail.End;
        }
        const auto& original = before[from];
        const bool copy = original.Wire() == after[dst].Wire();
        const bool parsed = !copy && original.Kind() == 2 && table.Parse(original.Payload());
        if (copy || (parsed && fresh.ReadLike(table, after[dst].Payload()))) {
            header(copy ? MoveCopy : from == src ? Change
                                                 : MoveUpdate);
            if (from != src) {
                s.WriteLong(before[from].Data - base.data());
            }
            if (!copy) {
                if (!TransferColumns<false>(s, edits, table, &fresh, nullptr, original, budget)) {
                    return {};
                }
                used = true;
            }
            ++src;
            ++dst;
            continue;
        }
        const auto tag = before[src].Tag;
        ui32 a = src + 1;
        ui32 b = dst + 1;
        if (!parsed) {
            while (a < before.size() && before[a].Tag == tag && b < after.size() && after[b].Tag == tag && before[a].Wire() != after[b].Wire()) {
                TTable other;
                if (before[a].Kind() == 2 && other.Parse(before[a].Payload())) {
                    break;
                }
                ++a;
                ++b;
            }
        }
        if (!span(a - src, b - dst)) {
            return {};
        }
    }
    s.Put(0, 1);
    return used ? std::move(s).Finish() : std::string{};
}

void DecodeArrays(std::string_view base, std::string_view padded, TOutput& out)
{
    TWorkBudget budget;
    auto remaining = base;
    auto take = [&] (ui32 count) {
        Require(budget.Take(count));
        const auto start = remaining;
        for (ui32 i = 0; i < count; ++i) {
            TField field{};
            Require(ReadWireField(remaining, field));
        }
        return start.substr(0, start.size() - remaining.size());
    };
    TBitReader s(padded.substr(1));
    TArrayEdits edits;
    TField sample{};
    TTable pattern;
    TTable table;
    bool firstEdit = true;
    do {
        Require(budget.Take());
        ui32 skip;
        ui32 type;
        if (firstEdit) {
            const auto code = static_cast<ui8>(padded[0]);
            Require(code & ArrayMarker);
            skip = (code & ~ArrayMarker) >> 2;
            Require(skip <= LongSkip);
            type = code & 3;
            firstEdit = false;
        } else {
            const ui32 code = s.Look();
            const auto prefix = code & 1 ? 4 : 1;
            skip = code & 1 ? 1 + ((code >> 1) & 7) : 0;
            const auto action = code >> prefix;
            type = action & 1 ? (action >> 1) & 3 : Change;
            Require(!(action & 1) || type != Change);
            s.Advance(prefix + (action & 1 ? 3 : 1));
        }
        if (skip == LongSkip) {
            const auto length = s.Number(0, 12);
            Require(length && length <= remaining.size());
            out.Append(remaining.substr(0, length));
            remaining.remove_prefix(length);
        } else if (skip) {
            out.Append(take(skip));
        }
        if (type == Span) {
            const auto count = s.Number(0, 3);
            const auto old = take(count);
            if (!s.Get(1)) {
                Require(count);
                continue;
            }
            if (s.Get(1)) {
                if (!sample.Data) {
                    const auto offset = s.ReadLong();
                    Require(offset < base.size());
                    auto source = base.substr(offset);
                    Require(ReadWireField(source, sample) && sample.Kind() == 2 && pattern.Parse(sample.Payload()));
                }
                AppendNumber(out, sample.Tag, 0);
                const auto length = out.BeginLength();
                const ui32 size = s.Number(0, 3);
                Require(size <= 32);
                for (ui32 i = 0; i < size; ++i) {
                    *out.Extend(1) = s.Get(8);
                }
                const auto num = s.Number(0, 2) + 1;
                Require(num <= MaxRows && budget.Take(sample.Size + pattern.GetCellCount(num)));
                AppendNumber(out, pattern.KeyTag, 0);
                const auto start = out.BeginLength();
                for (ui32 i = 0; i < num; ++i) {
                    AppendNumber(out, edits.Key(s, 0), 0);
                }
                out.EndLength(start);
                char data[8 * MaxRows];
                for (ui32 k = 0; k < pattern.Size; ++k) {
                    const auto& col = pattern.Columns[k];
                    for (ui32 i = 0; i < num; ++i) {
                        auto word = HostToLittle(edits.Word(s, k, col.Width, 0, 0));
                        std::memcpy(data + col.Width * i, &word, col.Width);
                    }
                    col.Write(out, {data, col.Width * num});
                }
                out.Append(pattern.Suffix);
                out.EndLength(length);
                continue;
            }
            const auto raw = s.Get(1);
            const auto size = s.ReadLong();
            Require(size && size <= s.BitsLeft() / 8 && size <= MaxValueSize);
            if (raw) {
                Require(size <= 96);
                auto* bytes = out.Extend(size);
                for (ui32 i = 0; i < size; ++i) {
                    bytes[i] = s.Get(8);
                }
            } else {
                std::string bytes(size + 8, 0);
                for (ui32 i = 0; i < size; ++i) {
                    bytes[i] = s.Get(8);
                }
                if (FrameMode(bytes[0]) == EMode::Word) {
                    DecodeBytes(old, std::string_view(bytes).substr(0, size), out);
                } else {
                    DecodeQuick(old, bytes, out);
                }
            }
            continue;
        }
        TField field{};
        if (type == Change) {
            Require(budget.Take() && ReadWireField(remaining, field));
        } else {
            const auto offset = s.ReadLong();
            Require(offset < base.size());
            auto wire = base.substr(offset);
            Require(ReadWireField(wire, field));
            take(1);
        }
        if (type == MoveCopy) {
            out.Append(field.Wire());
        } else {
            Require(field.Kind() == 2 && table.Parse(field.Payload()));
            if (table.IsPair()) {
                Require(TransferColumns<true>(s, edits, table, nullptr, &out, field, budget));
            } else {
                Require(TransferColumns<false>(s, edits, table, nullptr, &out, field, budget));
            }
        }
    } while (s.Get(1));
    s.Finish();
    out.Append(remaining);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
