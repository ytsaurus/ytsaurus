#include "bits.h"
#include "fields.h"
#include "match.h"

#include <util/generic/string.h>

#include <array>
#include <memory>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 MaxLiterals = 256_KB;
constexpr ui32 ScaleBits = 10;
constexpr ui32 Scale = 1 << ScaleBits;
constexpr ui32 InitialState = 1 << 16;
constexpr ui32 Lanes = 4;
constexpr ui32 HeaderSize = Lanes * sizeof(ui32);
constexpr ui32 MinPackedSize = 48;

void PutNumber(std::string& data, ui32 value)
{
    ui8 bytes[5];
    const auto* end = TWireOutput::WriteVarint32ToArray(value, bytes);
    data.append(reinterpret_cast<const char*>(bytes), end - bytes);
}

ui32 GetNumber(std::string_view& data)
{
    ui32 value;
    Require(ReadPrefix(data, value));
    return value;
}

// Each column has its own byte distribution. A zero frequency starts a run of unused symbols.
void Pack(std::string& out, std::string_view bytes)
{
    if (bytes.empty()) {
        return;
    }
    const size_t start = out.size();
    auto raw = [&] {
        out.resize(start);
        out.push_back(0);
        out.append(bytes);
    };
    if (bytes.size() < MinPackedSize) {
        raw();
        return;
    }

    std::array<ui32, 256> counts{};
    for (ui8 c : bytes) {
        ++counts[c];
    }
    const ui32 peak = std::max_element(counts.begin(), counts.end()) - counts.begin();
    if (counts[peak] == bytes.size()) {
        out.push_back(1);
        out.push_back(static_cast<char>(peak));
        return;
    }
    if (counts[peak] * 64 < bytes.size()) {
        raw();
        return;
    }

    // Normalize to a power of two and leave one slot for every observed symbol.
    ui32 distinct = 0;
    for (auto count : counts) {
        distinct += count != 0;
    }
    out.push_back(2);
    ui32 remaining = Scale;
    ui32 total = bytes.size();
    std::array<ui32, 256> starts{};
    ui32 zeros = 0;
    for (ui32 i = 0; i < counts.size(); ++i) {
        const auto count = counts[i];
        if (!count) {
            ++zeros;
            continue;
        }
        if (zeros) {
            out.push_back(0);
            out.push_back(static_cast<char>(zeros));
            zeros = 0;
        }
        const ui32 freq = std::clamp<ui32>((count * remaining + total / 2) / total, 1, remaining - distinct + 1);
        starts[i] = Scale - remaining;
        counts[i] = freq;
        PutNumber(out, freq);
        remaining -= freq;
        total -= count;
        --distinct;
    }

    // rANS emits the low word first, in reverse order.
    std::string buffer;
    ResizeUninitialized(buffer, bytes.size() + HeaderSize);
    auto* p = buffer.data() + buffer.size();
    std::array<ui32, Lanes> states{};
    states.fill(InitialState);
    for (size_t i = bytes.size(); i > 0; --i) {
        auto& state = states[(i - 1) % Lanes];
        const ui8 symbol = bytes[i - 1];
        const ui32 freq = counts[symbol];
        if ((state >> (32 - ScaleBits)) >= freq) {
            if (p < buffer.data() + HeaderSize + 2) {
                raw();
                return;
            }
            p -= 2;
            WriteUnaligned<ui16>(p, HostToLittle(static_cast<ui16>(state)));
            state >>= 16;
        }
        state = (state / freq << ScaleBits) + (state % freq) + starts[symbol];
    }
    p -= HeaderSize;
    for (ui32 lane = 0; lane < Lanes; ++lane) {
        WriteUnaligned<ui32>(p + lane * sizeof(ui32), HostToLittle(states[lane]));
    }
    const auto length = buffer.data() + buffer.size() - p;
    if (out.size() - start + length >= bytes.size() + 1) {
        raw();
        return;
    }
    out.append(p, length);
}

std::string_view Unpack(std::string_view& data, ui32 size, std::string& storage)
{
    if (!size) {
        return {};
    }
    Require(!data.empty());
    const ui8 kind = data.front();
    data.remove_prefix(1);
    if (!kind) {
        Require(data.size() >= size);
        auto bytes = data.substr(0, size);
        data.remove_prefix(size);
        return bytes;
    }
    Require(size >= MinPackedSize);
    if (kind == 1) {
        Require(!data.empty());
        storage.assign(size, data.front());
        data.remove_prefix(1);
        return storage;
    }
    Require(kind == 2);

    std::array<ui32, Scale> table{};
    ui32 filled = 0;
    ui32 symbol = 0;
    while (filled < Scale) {
        const auto freq = GetNumber(data);
        if (!freq) {
            Require(!data.empty() && data.front() != 0);
            symbol += static_cast<ui8>(data.front());
            data.remove_prefix(1);
            Require(symbol < 256);
            continue;
        }
        Require(symbol < 256 && freq <= Scale - filled);
        for (ui32 i = 0; i < freq; ++i) {
            table[filled++] = (freq << 20) | (i << 8) | symbol;
        }
        ++symbol;
    }
    Require(data.size() >= HeaderSize);
    std::array<ui32, Lanes> states{};
    for (auto& state : states) {
        state = LittleToHost(ReadUnaligned<ui32>(data.data()));
        Require(state >= InitialState);
        data.remove_prefix(sizeof(ui32));
    }
    ResizeUninitialized(storage, size);
    auto decode = [&] (ui32& state) {
        const auto slot = table[state & (Scale - 1)];
        state = (state >> ScaleBits) * (slot >> 20) + ((slot >> 8) & (Scale - 1));
        return static_cast<char>(slot);
    };
    ui32 i = 0;
    for (; i + Lanes <= size; i += Lanes) {
        for (ui32 lane = 0; lane < Lanes; ++lane) {
            storage[i + lane] = decode(states[lane]);
        }
        // Each state can consume at most one word. The verified checksum
        // allows reading all four words before we know which ones are needed.
        static_assert(Lanes * sizeof(ui16) <= sizeof(ui64));
        auto words = LittleToHost(ReadUnaligned<ui64>(data.data()));
        ui32 consumed = 0;
        for (auto& state : states) {
            const bool need = state < InitialState;
            state = need ? (state << 16) | static_cast<ui16>(words) : state;
            words = need ? words >> 16 : words;
            consumed += need * sizeof(ui16);
        }
        Require(consumed <= data.size());
        data.remove_prefix(consumed);
    }
    for (; i < size; ++i) {
        auto& state = states[i % Lanes];
        storage[i] = decode(state);
        if (state < InitialState) {
            Require(data.size() >= 2);
            state = (state << 16) | LittleToHost(ReadUnaligned<ui16>(data.data()));
            data.remove_prefix(2);
        }
    }
    for (auto state : states) {
        Require(state == InitialState);
    }
    return storage;
}

////////////////////////////////////////////////////////////////////////////////

struct TMatch
{
    ui32 Position = 0;
    ui32 Length = 0;
    int Score = 0;
    bool Local = false;
};

ui32 ZigZag(ui32 value)
{
    return (value << 1) ^ (0u - (value >> 31));
}

struct TPositions
{
    ui32 Shift = 0;
    ui32 Previous = 0;
    ui32 Distance = 0;

    void Move(ui32 shift)
    {
        if (shift != Shift) {
            Previous = std::exchange(Shift, shift);
        }
    }
};

// A reference points into the base or into the already decoded value.
constexpr ui32 Local = 32;

// Split an integer into a small symbol and low bits. Lengths retain three mantissa bits.
template <ui32 Group>
Y_FORCE_INLINE void WriteCode(std::string& symbols, TBitWriter& bits, ui32 value, ui32 tag = 0)
{
    const ui32 width = std::bit_width(value | Group) - std::bit_width(Group);
    symbols.push_back(static_cast<char>(tag + (value >> width) + width * Group));
    bits.Put(value & ((1u << width) - 1), width);
}

template <ui32 Group>
Y_FORCE_INLINE ui32 ReadCode(ui32 code, ui32 width, ui64 bits)
{
    return ((code - width * Group) << width) | (bits & ((1u << width) - 1));
}

struct TLengthCode
{
    ui32 High;
    ui32 Width;
    ui32 Mask;
};

constexpr auto LengthTable = [] {
    std::array<TLengthCode, 256> table{};
    for (ui32 code = 0; code < 200; ++code) {
        const auto width = std::max<ui32>(1, code / 8) - 1;
        table[code] = {(code - width * 8) << width, width, (1u << width) - 1};
    }
    return table;
}();

class TBlock
{
public:
    bool Full() const
    {
        return Lengths_.size() == MaxEdits;
    }

    void Add(std::string_view gap, ui32 offset, const TMatch& match)
    {
        Literals_.append(gap);
        WriteCode<8>(Gaps_, Bits_, gap.size());
        WriteCode<8>(Lengths_, Bits_, match.Length - MinDenseCopy);
        if (match.Local) {
            const ui32 distance = offset - match.Position;
            WriteCode<1>(Offsets_, Bits_, distance == Positions_.Distance ? 0 : distance, Local);
            Positions_.Distance = distance;
        } else {
            const ui32 shift = match.Position - offset;
            ui32 code = 0;
            if (shift != Positions_.Shift) {
                code = shift == Positions_.Previous ? 1 : ZigZag(shift - Positions_.Shift) + 1;
            }
            WriteCode<1>(Offsets_, Bits_, code);
            Positions_.Move(shift);
        }
    }

    const TPositions& Positions() const
    {
        return Positions_;
    }

    void Flush(std::string& out, std::string_view tail)
    {
        Literals_.append(tail);
        PutNumber(out, Lengths_.size());
        PutNumber(out, Literals_.size());
        auto bits = std::move(Bits_).Finish();
        PutNumber(out, bits.size() - 1);
        Pack(out, Gaps_);
        Pack(out, Lengths_);
        Pack(out, Offsets_);
        Pack(out, Literals_);
        out.append(bits, 1);
        *this = TBlock{};
    }

    size_t Space() const
    {
        return MaxLiterals - Literals_.size();
    }

private:
    TPositions Positions_;
    std::string Gaps_;
    std::string Lengths_;
    std::string Offsets_;
    std::string Literals_;
    TBitWriter Bits_{0};
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::string EncodeDense(std::string_view base, std::string_view value)
{
    const ui32 n = base.size();
    const ui32 m = value.size();
    constexpr ui32 Stride = 4;
    const auto shift = 64 - std::clamp<int>(std::bit_width(n / Stride), 7, 20);
    const auto localShift = 64 - std::clamp<int>(std::bit_width(m), 7, 17);
    constexpr ui64 Factor = 0x9e3779b185ebca87ULL;
    auto hash = [&] (ui64 word) {
        return (LittleToHost(word) * Factor) >> shift;
    };
    auto localHash = [&] (ui64 word) {
        return ((LittleToHost(word) << 8) * Factor) >> localShift;
    };
    auto index = std::make_unique<ui32[]>(1u << (64 - shift));
    auto recent = std::make_unique<ui32[]>(1u << (64 - localShift));
    // Fill the common tail first, so that matches in the edited region win collisions.
    constexpr ui32 ChunkSize = 1_KB;
    ui32 tail = 0;
    while (tail + ChunkSize <= std::min(n, m) &&
        base.substr(n - tail - ChunkSize, ChunkSize) == value.substr(m - tail - ChunkSize, ChunkSize))
    {
        tail += ChunkSize;
    }
    const auto split = (n - tail) / Stride * Stride;
    auto indexRange = [&] (ui32 begin, ui32 end) {
        for (ui32 i = begin; i < end && i + 8 <= n; i += Stride) {
            index[hash(ReadUnaligned<ui64>(base.data() + i))] = i;
        }
    };
    indexRange(split, n);
    indexRange(0, split);

    // A block carries the command count, literal count and extra-bit byte
    // count, followed by four symbol streams and the low bits of all codes.
    std::string result{static_cast<char>(EMode::Structured), static_cast<char>(DenseMarker)};
    PutNumber(result, m);
    TBlock block;
    ui32 baseEnd = 0;
    auto find = [&] (ui32 i) {
        TMatch best;
        const auto word = ReadUnaligned<ui64>(value.data() + i);
        auto probe = [&] (ui32 pos, bool local, ui32 minimum, int cost) {
            auto source = local ? value : base;
            if (source.size() < 8 || pos > source.size() - 8 || (local && pos >= i)) {
                return;
            }
            const auto diff = LittleToHost(ReadUnaligned<ui64>(source.data() + pos) ^ word);
            if (static_cast<ui32>(diff)) {
                return;
            }
            const ui32 length = diff ? std::countr_zero(diff) / 8 : 8 + CommonPrefix(source.substr(pos + 8), value.substr(i + 8));
            const int score = 5 * static_cast<int>(length) - cost;
            if (length >= minimum && score > best.Score) {
                best = {pos, length, score, local};
            }
        };
        const auto& positions = block.Positions();
        const auto previous = std::exchange(recent[localHash(word)], i);
        probe(i + positions.Shift, false, MinDenseCopy, 0);
        if (best.Length < 32) {
            // A second probe at the same offset cannot beat the zero-cost match.
            if (n - m != positions.Shift) {
                probe(n - m + i, false, 8, 8);
            }
            if (positions.Previous != positions.Shift) {
                probe(i + positions.Previous, false, 5, 4);
            }
            probe(baseEnd, false, 5, 5);
            probe(i - positions.Distance, true, MinDenseCopy, 3);
            probe(previous, true, 6, std::bit_width(i - previous) + 3);
            const auto from = index[hash(word)];
            probe(from, false, 12, std::bit_width(ZigZag(from - i - positions.Shift)) + 4);
        }
        return best;
    };

    ui32 last = 0;
    for (ui32 i = 0; i + 8 <= m;) {
        if (i - last == block.Space() || block.Full()) {
            block.Flush(result, value.substr(last, i - last));
            last = i;
        }
        auto match = find(i);
        if (!match.Length) {
            // Thin out failed probes inside long stretches of literal data.
            const auto step = 1 + std::min(32u, (i - last) >> 4);
            i += std::min<size_t>(step, block.Space() - (i - last));
            continue;
        }
        if (match.Length < 64 && i + 9 <= m) {
            auto next = find(i + 1);
            if (next.Score > match.Score + 5) {
                match = next;
                ++i;
            }
        }
        const auto source = match.Local ? value : base;
        while (i > last && match.Position && value[i - 1] == source[match.Position - 1]) {
            --match.Position;
            --i;
            ++match.Length;
        }
        block.Add(value.substr(last, i - last), i, match);
        last = i + match.Length;
        if (!match.Local) {
            baseEnd = match.Position + match.Length;
        }
        i = last;
    }
    if (m - last > block.Space()) {
        const auto chunk = block.Space();
        block.Flush(result, value.substr(last, chunk));
        last += chunk;
    }
    block.Flush(result, value.substr(last));
    return result;
}

void DecodeDense(std::string_view base, std::string_view padded, TOutput& out)
{
    auto input = padded.substr(0, padded.size() - sizeof(ui64));
    const auto size = GetNumber(input);
    out.ValidateSpace(size);
    Require(size && !input.empty());
    char* dst = nullptr;
    ui32 used = 0;
    while (!input.empty()) {
        const auto count = GetNumber(input);
        const auto literalCount = GetNumber(input);
        const auto bitBytes = GetNumber(input);
        Require(count <= MaxEdits && literalCount <= MaxLiterals && count + literalCount > 0);
        Require(count * MinDenseCopy + literalCount <= size - used);

        std::string storage[4];
        const auto gaps = Unpack(input, count, storage[0]);
        const auto lengths = Unpack(input, count, storage[1]);
        const auto offsets = Unpack(input, count, storage[2]);
        auto literals = Unpack(input, literalCount, storage[3]);
        Require(bitBytes <= input.size());
        TBitReader bits(std::string_view(input.data(), bitBytes + sizeof(ui64)));
        input.remove_prefix(bitBytes);
        if (!dst) {
            dst = out.Extend(size);
        }
        TPositions positions;
        for (ui32 i = 0; i < count; ++i) {
            const ui8 gapCode = gaps[i];
            const ui8 lengthCode = lengths[i];
            const ui8 symbol = offsets[i];
            Require(gapCode < 136 && lengthCode < 200 && symbol < 2 * Local);
            const auto gapInfo = LengthTable[gapCode];
            const auto lengthInfo = LengthTable[lengthCode];
            const auto offsetBits = std::max<ui32>(1, symbol % Local) - 1;
            const auto word = bits.Look();
            const auto gap = gapInfo.High | (static_cast<ui32>(word) & gapInfo.Mask);
            const auto length = (lengthInfo.High | (static_cast<ui32>(word >> gapInfo.Width) & lengthInfo.Mask)) + MinDenseCopy;
            const auto prefix = gapInfo.Width + lengthInfo.Width;
            Require(gap <= literals.size());
            // Only exceptionally long commands need a second word.
            ui32 code;
            if (Y_LIKELY(prefix + offsetBits <= 57)) {
                bits.Advance(prefix + offsetBits);
                code = ReadCode<1>(symbol % Local, offsetBits, word >> prefix);
            } else {
                bits.Advance(prefix);
                code = ReadCode<1>(symbol % Local, offsetBits, bits.Get(offsetBits));
            }
            Require(gap <= size - used && length <= size - used - gap);
            if (gap) {
                std::memcpy(dst + used, literals.data(), gap);
                literals.remove_prefix(gap);
                used += gap;
            }
            if (symbol >= Local) {
                if (code) {
                    positions.Distance = code;
                }
                Require(positions.Distance && positions.Distance <= used);
                // Grow a repeating pattern by copying the prefix already written.
                const auto start = used - positions.Distance;
                ui32 left = length;
                do {
                    const auto chunk = std::min(left, used - start);
                    std::memcpy(dst + used, dst + start, chunk);
                    used += chunk;
                    left -= chunk;
                } while (left);
            } else {
                if (code) {
                    const auto zig = code - 1;
                    positions.Move(code == 1 ? positions.Previous : positions.Shift + ((zig >> 1) ^ (0u - (zig & 1))));
                }
                const ui32 from = used + positions.Shift;
                Require(from <= base.size() && length <= base.size() - from);
                std::memcpy(dst + used, base.data() + from, length);
                used += length;
            }
        }
        Require(literals.size() <= size - used);
        if (!literals.empty()) {
            std::memcpy(dst + used, literals.data(), literals.size());
            used += literals.size();
        }
        bits.Finish();
    }
    Require(used == size);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
