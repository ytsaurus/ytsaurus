#include "literals.h"
#include "match.h"
#include "output.h"
#include "recent.h"

#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

#include <cmath>
#include <cstring>
#include <limits>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

// One changed little-endian word. The base length determines how many
// positions exist, so the two integers can share a single code.
std::string EncodeWord(std::string_view base, std::string_view value, ui32 offset)
{
    const ui32 count = base.size() - sizeof(ui32) + 1;
    const ui32 pos = std::min(offset, count - 1);
    const ui32 before = LittleToHost(ReadUnaligned<ui32>(base.data() + pos));
    const ui32 after = LittleToHost(ReadUnaligned<ui32>(value.data() + pos));
    const ui32 delta = after - before;
    Y_ASSERT(delta);
    return EncodeCode(EMode::Word, static_cast<ui64>(delta - 1) * count + pos);
}

void DecodeWord(std::string_view base, std::string_view frame, TOutput& out)
{
    Require(base.size() >= sizeof(ui32));
    const ui64 code = DecodeCode(EMode::Word, frame);
    const ui32 count = base.size() - sizeof(ui32) + 1;
    Require(code / count < std::numeric_limits<ui32>::max());
    const ui32 pos = code % count;
    const ui32 delta = 1 + code / count;
    const ui32 before = LittleToHost(ReadUnaligned<ui32>(base.data() + pos));
    const ui32 after = HostToLittle(before + delta);
    out.ValidateSpace(base.size());
    out.Reserve(base.size());
    out.Append(base.substr(0, pos));
    out.Append({reinterpret_cast<const char*>(&after), sizeof(after)});
    out.Append(base.substr(pos + sizeof(after)));
}

// A jump is relative to the position after a same-size replacement.
// Moving a range often induces two jumps of opposite sign.
struct TJumps
{
    TModel<3, 4> Repeat{17, 1, 2};
    TModel<2> Backward{9, 10};
    TModel<3, 4> Prediction{31, 4};
    TModel<18, 8> Magnitude{1, 3, 3, 4, 4, 6, 6, 7, 7, 5, 4, 3, 2};
    int Last = 0;
    int BeforeLast = 0;

    template <class TStream>
    int Code(TStream& stream, int jump)
    {
        const ui32 same = Last ? Repeat.Symbol(stream, jump == Last ? 1 : jump == -Last ? 2
                                                                                        : 0)
                               : 0;
        if (same) {
            jump = same == 1 ? Last : -Last;
        } else {
            const bool back = Backward.Symbol(stream, jump < 0);
            const int correction = jump + Last;
            const bool nearby = Last && std::abs(correction) < 16 && std::abs(jump) > 15;
            const bool older = BeforeLast && std::abs(jump) == std::abs(BeforeLast);
            const ui32 kind = Prediction.Symbol(stream, nearby ? 1 : older ? 2
                                                                           : 0);
            if (kind == 1) {
                jump = static_cast<int>(stream.Bits(correction + 16, 5)) - 16 - Last;
            } else {
                const int size = kind == 2 ? std::abs(BeforeLast) : Magnitude.Integer(stream, std::abs(jump));
                jump = back ? -size : size;
            }
            Require(jump != 0 && (jump < 0) == back);
        }
        BeforeLast = Last;
        Last = jump;
        return jump;
    }
};

enum EForm : ui32
{
    ReplaceOne,
    ReplaceTwo,
    ReplaceThree,
    ReplaceLong,
    Move,
    MoveAndInsert,
    Insert,
};

ui32 Form(const TEdit& edit)
{
    if (!edit.Add) {
        return Move;
    }
    if (edit.Drop == static_cast<int>(edit.Add)) {
        return std::min<ui32>(4, edit.Add) - 1;
    }
    return edit.Drop ? MoveAndInsert : Insert;
}

struct TCommands
{
    TModel<17> First{2, 2, 1, 2, 1, 1, 2, 2, 3, 3, 4, 3, 6, 7, 6, 3, 5};
    TModel<17, 4> Gap[4] = {
        {5, 4, 5, 4, 4, 4, 3, 2, 2, 2, 2},
        {4, 2, 3, 6, 5, 8, 3, 3, 3, 3, 2, 2},
        {1, 1, 4, 7, 5, 4, 2, 2, 2, 2, 2},
        {3, 3, 3, 3, 3, 3, 2, 2, 2, 2},
    };
    TModel<2, 4> SameGap{18, 3};
    TModel<2> SameTag{9};

    TModel<7, 8> FirstForm{17, 10, 5, 13, 7, 4};
    TModel<7, 8> NextForm[4] = {
        {6, 6, 6, 4, 6, 6},
        {3, 2, 3, 4, 6, 6},
        {6, 4, 4, 8, 10, 16},
        {14, 4, 3, 3, 3, 6},
    };
    TModel<13, 16> LongSize{26, 16, 13, 10, 14, 8, 7, 2, 4, 1, 4};
    TModel<13, 16> InsertSize{16, 21, 30, 22, 14, 7, 3};
    TModel<2> Only{11, 5};
    TModel<2> End{9, 2};
    TJumps Jumps;
    ui32 PreviousStart = 0;
    ui32 PreviousGap = 0;
    ui32 Context = 0;

    template <class TStream>
    ui32 Keep(TStream& stream, std::string_view base, ui32 src, ui32 step, ui32 keep)
    {
        if (!step) {
            return First.Position(stream, base.size(), keep);
        }
        if (step > 1 && SameGap.Symbol(stream, keep == PreviousGap)) {
            return PreviousGap;
        }
        if (PreviousStart && src < base.size()) {
            const auto next = base.substr(src, 96).find(base[PreviousStart - 1]);
            if (next != std::string_view::npos && SameTag.Symbol(stream, keep == next + 1)) {
                return next + 1;
            }
        }
        Require(src < base.size());
        return 1 + Gap[Context].Position(stream, base.size() - src - 1, keep - 1);
    }

    template <class TStream>
    TEdit Transfer(TStream& stream, std::string_view base, ui32 src, ui32 step, TEdit edit = {})
    {
        const ui32 keep = Keep(stream, base, src, step, edit.Keep);
        Require((!step || keep > 0) && keep <= base.size() - src);
        PreviousGap = keep;
        PreviousStart = src + keep;
        const ui32 form = (step ? NextForm[Context] : FirstForm).Symbol(stream, Form(edit));
        constexpr ui8 NextContext[] = {3, 0, 0, 1, 1, 2, 2};
        Context = NextContext[form];

        ui32 size = 0;
        if (form <= ReplaceThree) {
            size = form + 1;
        } else if (form == ReplaceLong) {
            size = 4 + LongSize.Integer(stream, edit.Add - 4);
        } else if (form >= MoveAndInsert) {
            size = 1 + InsertSize.Integer(stream, edit.Add - 1);
        }
        Require(size <= MaxValueSize);
        int drop = form == Insert ? 0 : static_cast<int>(size);
        if (form == Move || form == MoveAndInsert) {
            drop += Jumps.Code(stream, edit.Drop - static_cast<int>(edit.Add));
            Require(drop != 0);
        }
        Require(drop >= -static_cast<int>(PreviousStart) && drop <= static_cast<int>(base.size() - PreviousStart));
        return {keep, drop, size};
    }
};

struct TLiterals
{
    TLiteralModel Literals;
    TRecent<> Recent[3] = {{3, 1}, {2, 1}, {4, 1}};
    TModel<6> Single;
    TModel<9, 8> High[2] = {{10, 8, 10, 14, 8, 8, 12, 8}, {9, 14, 11, 10, 8, 8, 9, 3}};
    TModel<2> Sign[2] = {{5, 2}, {5, 2}};
    TModel<5> Small{8, 1, 1, 3, 6};
    TModel<2, 4> Dense{1, 4};
    TModel<9, 8> Width{20, 11, 9, 9, 8, 9, 8, 4};

    template <class TStream>
    ui32 Difference(TStream& stream, ui32 old, ui32 value, ui32 size)
    {
        const ui32 mask = (1u << (size * 8)) - 1;
        const ui32 forward = (value - old) & mask;
        const bool back = forward > (mask >> 1);
        const ui32 difference = back ? (-forward & mask) : forward;

        bool negative;
        ui32 magnitude;
        if (size == 1) {
            const ui32 code = difference ? std::min<ui32>(5, std::bit_width(difference) - 1) : 5;
            const ui32 width = Single.Symbol(stream, code);
            if (width == 5) {
                return stream.Bits(value, 8);
            }
            negative = stream.Bits(back, 1);
            magnitude = (1u << width) | stream.Bits(difference & ((1u << width) - 1), width);
        } else {
            const ui32 lowBits = (size - 1) * 8;
            const ui32 high = High[size - 2].Symbol(stream, std::bit_width(difference >> lowBits));
            negative = Sign[size - 2].Symbol(stream, back);
            const ui32 width = high ? lowBits + high - 1 : lowBits;
            magnitude = stream.Bits(difference & ((1u << width) - 1), width);
            if (high) {
                magnitude |= 1u << width;
            }
        }
        return (old + (negative ? -magnitude : magnitude)) & mask;
    }

    template <class TStream>
    ui64 Word(TStream& stream, std::string_view old, ui32 size, bool replacing, ui64 value = 0)
    {
        auto& recent = Recent[size - 1];
        if (recent.Reuse(stream, value)) {
            return value;
        }
        if (replacing) {
            value = Difference(stream, LoadSmallWord(old.data(), size), value, size);
        } else if (size == 1 && !old.empty()) {
            int diff = static_cast<i8>(value - old.front());
            const ui32 code = diff == 1 ? 1 : diff == -1 ? 2
                : std::abs(diff) < 5                     ? 3
                : std::abs(diff) < 17                    ? 4
                                                         : 0;
            const ui32 kind = Small.Symbol(stream, code);
            if (kind) {
                if (kind <= 2) {
                    diff = kind == 1 ? 1 : -1;
                } else {
                    const ui32 width = kind == 3 ? 4 : 6;
                    diff = stream.Bits(diff & ((1u << width) - 1), width);
                    if (diff >= (1 << (width - 1))) {
                        diff -= 1 << width;
                    }
                }
                value = static_cast<ui8>(old.front() + diff);
            } else {
                value = stream.Bits(value, 8);
            }
        } else {
            value = stream.Bits(value, 8 * size);
        }
        recent.Remember(value);
        return value;
    }

    // Track a frequent offset inside a dense region, e.g. a shifted quantized vector.
    template <class TStream, class TByte>
    void Residuals(TStream& stream, std::string_view old, TByte* bytes, ui32 size)
    {
        TModel<9, 8> shifted{34, 17, 5, 2};
        TModel<2> negative{6, 6};
        ui8 candidate = 0;
        ui32 votes = 0;
        for (ui32 i = 0; i < size; ++i) {
            const ui8 bias = votes >= 4 ? candidate : 0;
            int diff = 0;
            if constexpr (!TStream::Reading) {
                diff = static_cast<i8>(bytes[i] - old[i] - bias);
            }
            const ui32 magnitude = std::abs(diff);
            const ui32 width = (bias ? shifted : Width).Symbol(stream, std::bit_width(magnitude));
            ui8 delta = bias;
            if (width) {
                const bool minus = negative.Symbol(stream, diff < 0);
                const ui32 lead = 1u << (width - 1);
                const ui32 value = lead | stream.Bits(magnitude & (lead - 1), width - 1);
                Require(value <= (minus ? 128u : 127u));
                delta += minus ? -value : value;
            }
            if constexpr (TStream::Reading) {
                bytes[i] = static_cast<char>(old[i] + delta);
            }
            if (delta == candidate) {
                votes = std::min(votes + 1, 32u);
            } else if (votes) {
                --votes;
            } else {
                candidate = delta;
                votes = 1;
            }
        }
    }

    void Write(TRangeWriter& out, std::string_view old, std::string_view bytes, bool replacing)
    {
        const ui32 size = bytes.size();
        if (size <= 3) {
            Word(out, old, size, replacing, LoadSmallWord(bytes.data(), size));
        } else if (size >= 12 && replacing && Dense.Symbol(out, DeltaCost(old, bytes) <= 5 * size)) {
            Residuals(out, old, bytes.data(), size);
        } else {
            Literals.Write(out, bytes);
        }
    }

    void Read(TRangeReader& in, std::string_view old, TOutput& out, ui32 size, bool replacing)
    {
        if (size <= 3) {
            char* dst = out.Extend(size);
            const auto value = HostToLittle(Word(in, old, size, replacing));
            std::memcpy(dst, &value, size);
        } else if (size >= 12 && replacing && Dense.Symbol(in)) {
            char* dst = out.Extend(size);
            Residuals(in, old, dst, size);
        } else {
            Literals.Read(in, out, size);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

static bool WriteEdits(
    std::string_view base,
    std::string_view value,
    const TEdits& edits,
    size_t limit,
    TRangeWriter& stream)
{
    TCommands commands;
    TLiterals literals;
    ui32 src = 0;
    ui32 dst = 0;
    for (ui32 i = 0; i < edits.size(); ++i) {
        const auto [keep, drop, add] = commands.Transfer(stream, base, src, i, edits[i]);
        src += keep;
        dst += keep;
        if (add) {
            literals.Write(stream, base.substr(src), value.substr(dst, add), drop == static_cast<int>(add));
        }
        src += drop;
        dst += add;
        (i ? commands.End : commands.Only).Symbol(stream, i + 1 == edits.size());
        if (stream.Size() >= limit) {
            return false;
        }
    }
    return true;
}

bool EncodeEmbedded(std::string_view base, std::string_view value, size_t limit, TRangeWriter& stream, ui32 maxProbes)
{
    const auto attempt = [&] (TRangeWriter& trial, ui32 stride) {
        const auto edits = FindEdits(base, value, stride, /*mergeDense*/ true, maxProbes);
        return !edits.empty() && WriteEdits(base, value, edits, limit, trial);
    };
    if (value.size() < 64 || base.size() != value.size()) {
        return attempt(stream, 1);
    }

    auto aligned = stream;
    const bool ok = attempt(stream, 1);
    if ((!ok || stream.Size() >= 64) && attempt(aligned, 0) && (!ok || aligned.ShorterThan(stream))) {
        stream = std::move(aligned);
        return true;
    }
    return ok;
}

std::string TryEncodeWord(std::string_view base, std::string_view value, const TEdits& edits)
{
    if (edits.size() == 1 && base.size() == value.size() && base.size() >= sizeof(ui32) &&
        edits.front().Add && edits.front().Add <= sizeof(ui32)) {
        return EncodeWord(base, value, edits.front().Keep);
    }
    return {};
}

static std::string EncodeEdits(std::string_view base, std::string_view value, size_t limit, ui32 stride, ui32 maxProbes)
{
    const auto edits = FindEdits(base, value, stride, /*mergeDense*/ true, maxProbes);
    if (edits.empty()) {
        return {};
    }

    auto word = TryEncodeWord(base, value, edits);
    if (!word.empty()) {
        limit = std::min(limit, word.size());
        if (limit == 1) {
            return word;
        }
    }

    TRangeWriter stream(EMode::Bytes);
    if (!WriteEdits(base, value, edits, limit, stream)) {
        return word;
    }
    auto frame = std::move(stream).Finish();
    if (!word.empty() && word.size() <= frame.size()) {
        return word;
    }
    return frame;
}

std::string EncodeBytes(std::string_view base, std::string_view value, size_t limit, const TEncoderOptions& options)
{
    const auto maxProbes = options.MaxMatchProbes;
    // Guessed packed arrays can miss long byte matches. Keep the full
    // index for large untyped inputs and compare byte edits even at equal size.
    const bool sparse = limit <= base.size() / 8 && (options.Descriptor || base.size() < 64_KB);
    const bool sameSize = base.size() == value.size();
    if (limit <= value.size() && (limit <= 8 || (options.Descriptor && sparse && sameSize))) {
        if (sameSize && base.size() >= sizeof(ui32)) {
            const auto offset = CommonPrefix(base, value);
            const auto end = offset + sizeof(ui32);
            if (end >= base.size() || base.substr(end) == value.substr(end)) {
                return EncodeWord(base, value, offset);
            }
        }
        // A small fraction of a large message can still hide an expensive realignment.
        if (limit <= 256) {
            return {};
        }
    }
    const ui32 stride = !sparse ? 1 : limit <= base.size() / 128 ? 6
                                                                 : 3;
    auto result = EncodeEdits(base, value, sparse ? limit + limit / 8 : limit, stride, maxProbes);
    if (sparse && !result.empty() && base.size() < 4096) {
        auto deeper = EncodeEdits(base, value, std::min(limit, result.size()), 1, maxProbes);
        if (!deeper.empty() && deeper.size() < result.size()) {
            result = std::move(deeper);
        }
    }
    // Accidental short matches can break up a much cheaper dense numeric residual.
    if (limit > 32 && sameSize && value.size() >= 64 && (result.empty() || result.size() >= 64)) {
        auto aligned = EncodeEdits(base, value, result.empty() ? limit : result.size(), 0, maxProbes);
        if (!aligned.empty() && (result.empty() || aligned.size() < result.size())) {
            return aligned;
        }
    }
    return result;
}

void DecodeBytes(std::string_view base, std::string_view frame, TOutput& out)
{
    Require(!frame.empty());
    const auto mode = FrameMode(frame.front());
    if (mode == EMode::Word) {
        DecodeWord(base, frame, out);
        return;
    }
    Require(mode == EMode::Bytes);
    out.Reserve(std::min<size_t>(base.size(), 256_KB));
    TRangeReader stream(frame);
    DecodeEmbedded(base, stream, out);
    stream.Finish();
}

void DecodeEmbedded(std::string_view base, TRangeReader& stream, TOutput& out)
{
    TCommands commands;
    TLiterals literals;
    ui32 src = 0;
    for (ui32 i = 0;; ++i) {
        Require(i < MaxEdits);
        const auto [keep, drop, add] = commands.Transfer(stream, base, src, i);
        out.Append(base.substr(src, keep));
        src += keep;
        if (add) {
            literals.Read(stream, base.substr(src), out, add, drop == static_cast<int>(add));
        }
        src += drop;
        if ((i ? commands.End : commands.Only).Symbol(stream)) {
            break;
        }
    }
    out.Append(base.substr(src));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
