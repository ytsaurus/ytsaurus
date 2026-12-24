#include "match.h"
#include "output.h"

#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

#include <array>
#include <bit>
#include <cstdlib>
#include <cstring>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 Marker = static_cast<ui8>(EMode::Quick);

class TBitWriter
{
public:
    explicit TBitWriter(ui32 count)
    {
        Y_ASSERT(count && count <= MaxEdits);
        Local_[0] = static_cast<char>(Marker | std::min(count - 1, 3u));
        if (count >= 4) {
            WriteLong(count - 4);
        }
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

    ui32 ReadLong()
    {
        ui32 value = 0;
        for (ui32 shift = 0; shift < 28; shift += 7) {
            const auto byte = Get(8);
            value |= (byte & 127) << shift;
            if (byte < 128) {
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

// Canonical Huffman codes in least-significant-bit first order.
template <ui32 N, ui32 Bits>
class THuffman
{
public:
    consteval THuffman(std::array<ui8, N> lengths)
    {
        ui32 code = 0;
        ui32 symbols = 0;
        for (ui32 width = 1; width <= Bits; ++width) {
            code <<= 1;
            for (ui32 i = 0; i < N; ++i) {
                if (lengths[i] != width) {
                    continue;
                }
                ui32 reversed = 0;
                for (ui32 bit = 0; bit < width; ++bit) {
                    reversed = (reversed << 1) | ((code >> bit) & 1);
                }
                ++code;
                ++symbols;
                Codes_[i] = {static_cast<ui16>(reversed), static_cast<ui16>(width)};
                for (ui32 j = reversed; j < Tree_.size(); j += 1u << width) {
                    Tree_[j] = {static_cast<ui16>(i), static_cast<ui16>(width)};
                }
            }
        }
        if (code != Tree_.size() || symbols != N) {
            InvalidPatch();
        }
    }

    Y_FORCE_INLINE void Put(TBitWriter& out, ui32 symbol) const
    {
        Y_ASSERT(symbol < N);
        const auto code = Codes_[symbol];
        out.Put(code.Value, code.Length);
    }

    Y_FORCE_INLINE ui32 Read(TBitReader& in) const
    {
        const auto code = Tree_[in.Look() & (Tree_.size() - 1)];
        in.Advance(code.Length);
        return code.Value;
    }

private:
    struct TCode
    {
        ui16 Value;
        ui16 Length;
    };

    std::array<TCode, N> Codes_{};
    std::array<TCode, 1 << Bits> Tree_{};
};

enum EForm : ui32
{
    Word1,
    Word2,
    Word3,
    Word4,
    Replace,
    Move,
    Splice,
    RepeatValue,
    RepeatEdit,
    First,
};

constexpr ui32 Widths = 12;
constexpr ui32 LargeGap = 1u << (Widths - 2);

// Frequencies depend on the previous edit. Each symbol combines the edit
// form and the width of the copied prefix. A repeated edit includes the gap.
constexpr ui8 Context[] = {0, 1, 1, 0, 0, 2, 2, 1, 1, 3};
// One row per #EForm, one column per gap width. RepeatEdit reuses the gap.
// clang-format off
constexpr THuffman<RepeatEdit * Widths + 1, 9> Ops[] = {
    {{
        9, 5, 5, 5, 5, 5, 6, 7, 7, 7, 8, 8,
        9, 5, 6, 6, 7, 7, 8, 8, 8, 9, 9, 8,
        9, 5, 6, 5, 7, 7, 8, 8, 8, 8, 9, 9,
        9, 6, 6, 7, 8, 9, 9, 9, 9, 9, 9, 9,
        9, 4, 6, 7, 8, 8, 9, 9, 9, 9, 9, 9,
        9, 8, 8, 7, 7, 7, 6, 5, 6, 9, 9, 9,
        9, 4, 5, 5, 6, 6, 6, 6, 7, 8, 8, 9,
        9, 9, 8, 7, 8, 8, 8, 7, 9, 9, 9, 9,
        4,
    }},
    {{
        9, 8, 5, 6, 5, 7, 8, 7, 8, 8, 8, 9,
        9, 7, 5, 4, 5, 7, 7, 7, 6, 9, 9, 9,
        9, 5, 4, 5, 6, 6, 6, 6, 6, 8, 8, 8,
        9, 8, 7, 8, 9, 8, 9, 9, 9, 9, 9, 9,
        9, 6, 6, 7, 6, 8, 9, 9, 9, 9, 9, 9,
        9, 9, 8, 7, 7, 7, 8, 8, 9, 9, 9, 9,
        9, 6, 5, 7, 7, 8, 9, 9, 9, 9, 9, 9,
        9, 9, 8, 6, 5, 5, 6, 7, 7, 8, 8, 9,
        3,
    }},
    {{
        9, 9, 9, 5, 6, 6, 7, 5, 7, 6, 7, 7,
        9, 9, 9, 6, 6, 7, 7, 7, 8, 9, 9, 9,
        9, 9, 9, 5, 5, 6, 7, 6, 7, 8, 9, 8,
        9, 9, 9, 6, 7, 7, 8, 8, 9, 9, 9, 9,
        9, 9, 9, 6, 7, 7, 9, 9, 9, 9, 9, 9,
        9, 9, 9, 4, 4, 4, 5, 6, 6, 7, 8, 8,
        9, 9, 9, 4, 4, 5, 6, 6, 7, 7, 8, 8,
        9, 9, 9, 7, 7, 8, 9, 9, 9, 9, 9, 9,
        5,
    }},
    {{
        9, 4, 3, 7, 8, 6, 6, 6, 6, 6, 7, 5,
        9, 9, 7, 5, 9, 5, 6, 6, 6, 7, 8, 7,
        9, 9, 9, 4, 9, 4, 5, 4, 5, 5, 6, 6,
        9, 9, 9, 7, 9, 6, 8, 7, 7, 8, 9, 9,
        9, 9, 9, 9, 7, 9, 8, 9, 9, 9, 9, 9,
        9, 8, 8, 9, 9, 9, 8, 8, 8, 7, 8, 7,
        9, 9, 8, 9, 9, 9, 8, 7, 6, 7, 8, 8,
        9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9,
        9,
    }},
};
// clang-format on

constexpr THuffman<32, 8> Delta[] = {
    {{4, 3, 2, 3, 3, 3, 4, 5, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8}},
    {{8, 8, 8, 8, 8, 8, 7, 5, 4, 4, 3, 3, 3, 3, 3, 3, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8}},
    {{8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 7, 5, 3, 2, 3, 3, 4, 4, 4, 4, 8, 8, 8, 8, 8, 8, 8, 8}},
    {{8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 7, 7, 5, 5, 3, 3, 3, 3, 3, 3, 4, 5}},
};
constexpr THuffman<18, 7> Jumps{{3, 3, 7, 5, 4, 4, 5, 4, 4, 4, 4, 4, 4, 4, 4, 5, 6, 7}};
constexpr THuffman<18, 7> JumpAdd{{3, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 5, 6, 7, 7}};
constexpr THuffman<17, 7> Lengths{{3, 3, 2, 3, 5, 4, 5, 5, 4, 5, 6, 7, 7, 7, 7, 6, 4}};
constexpr THuffman<17, 7> More{{3, 2, 2, 4, 4, 7, 7, 5, 6, 7, 7, 6, 7, 7, 7, 7, 3}};
constexpr THuffman<32, 8> Words{{2, 2, 4, 4, 5, 4, 5, 5, 6, 6, 6, 6, 6, 6, 7, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 8, 8, 8, 8, 8, 8}};
constexpr THuffman<32, 7> Copies{{3, 3, 3, 3, 4, 4, 5, 5, 5, 5, 6, 5, 6, 6, 6, 6, 6, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7}};

struct TEntry : TEdit
{
    ui32 Word;
};

// Small edits can reuse either the entire command or its value and jump.
class TRecentEdits
{
public:
    static constexpr ui32 Capacity = 32;

    void Save(const TEntry& entry)
    {
        Entries_[Used_++ % Capacity] = entry;
    }

    const TEntry& At(ui32 distance) const
    {
        Require(distance < Used_ && distance < Capacity);
        return Entries_[(Used_ - 1 - distance) % Capacity];
    }

    ui32 Find(const TEntry& entry) const
    {
        ui32 found = Capacity;
        const auto size = std::min(Used_, Capacity);
        for (ui32 i = 0; i < size; ++i) {
            const auto& item = Entries_[(Used_ - 1 - i) % Capacity];
            if (item.Word == entry.Word && item.Add == entry.Add && item.Drop == entry.Drop) {
                if (item.Keep == entry.Keep) {
                    return i;
                }
                if (found == Capacity && entry.Add >= 2) {
                    found = i;
                }
            }
        }
        return found;
    }

private:
    TEntry Entries_[Capacity]{};
    ui32 Used_ = 0;
};

class TQuickWriter
{
public:
    explicit TQuickWriter(ui32 count)
        : Out_(count)
    {
    }

    void Write(const TEdit& edit, const char* before, const char* bytes)
    {
        const auto length = edit.Add;
        const bool aligned = edit.Drop == static_cast<int>(length);
        Require(length || !aligned);
        const ui32 word = length && length <= 4 ? LoadSmallWord(bytes, length) : 0;
        const TEntry entry{edit, word};
        const ui32 reuse = length <= 4 ? Recent_.Find(entry) : TRecentEdits::Capacity;
        const bool repeated = reuse < TRecentEdits::Capacity;
        if (repeated && Recent_.At(reuse).Keep == edit.Keep) {
            Ops[Context[Previous_]].Put(Out_, RepeatEdit * Widths);
            Previous_ = RepeatEdit;
            Copies.Put(Out_, reuse);
            Recent_.Save(entry);
            return;
        }
        Recent_.Save(entry);

        const ui32 form = repeated ? RepeatValue
            : aligned              ? std::min<ui32>(length - 1, Replace)
            : length               ? Splice
                                   : Move;
        const ui32 width = std::min<ui32>(Widths - 1, std::bit_width(edit.Keep));
        Ops[Context[Previous_]].Put(Out_, form * Widths + width);
        Previous_ = form;
        if (width == Widths - 1) {
            Out_.WriteLong(edit.Keep - LargeGap);
        } else if (width >= 2) {
            Out_.Put(edit.Keep ^ (1u << (width - 1)), width - 1);
        }

        if (form == RepeatValue) {
            Words.Put(Out_, reuse);
            return;
        }
        if (form == Replace) {
            WriteLength(length - 5, false);
        } else if (form == Move || form == Splice) {
            WriteJump(edit.Drop - static_cast<int>(length), form == Splice);
            if (!length) {
                return;
            }
            WriteLength(length - 1, true);
        }

        if (length <= 4) {
            if (aligned) {
                const ui32 bits = length * 8;
                const ui32 mask = (ui64{1} << bits) - 1;
                const ui32 diff = (word - LoadSmallWord(before, length)) & mask;
                const ui32 zigzag = ((diff << 1) ^ (0u - (diff >> (bits - 1)))) & mask;
                // The first differing byte was not part of the preceding copy.
                Require(zigzag);
                const ui32 n = std::bit_width(zigzag) - 1;
                Delta[length - 1].Put(Out_, n);
                Out_.Put(zigzag ^ (1u << n), n);
            } else {
                Out_.Put(word, 8 * length);
            }
            return;
        }
        ui32 pos = 0;
        for (; pos + 4 <= length; pos += 4) {
            Out_.Put(LittleToHost(ReadUnaligned<ui32>(bytes + pos)), 32);
        }
        if (pos < length) {
            Out_.Put(LoadSmallWord(bytes + pos, length - pos), 8 * (length - pos));
        }
    }

    std::string Finish() &&
    {
        return std::move(Out_).Finish();
    }

private:
    void WriteJump(int jump, bool splice)
    {
        const ui32 magnitude = std::abs(jump);
        const ui32 width = std::bit_width(magnitude);
        const ui32 code = jump == LastJump_ ? 0 : jump == -LastJump_ ? 1
                                                                     : std::min(17u, width + 1);
        (splice ? JumpAdd : Jumps).Put(Out_, code);
        if (code > 1) {
            if (code == 17) {
                Out_.Put(width - 16, 4);
            }
            Out_.Put(((magnitude ^ (1u << (width - 1))) << 1) | (jump < 0), width);
        }
        LastJump_ = jump;
    }

    void WriteLength(ui32 size, bool splice)
    {
        (splice ? Lengths : More).Put(Out_, std::min(size, 16u));
        if (size >= 16) {
            Out_.WriteLong(size - 16);
        }
    }

    TBitWriter Out_;
    TRecentEdits Recent_;
    int LastJump_ = 0;
    ui32 Previous_ = First;
};

class TQuickReader
{
public:
    explicit TQuickReader(std::string_view padded)
        : In_(padded)
    {
    }

    void Run(std::string_view base, ui32 count, TOutput& out)
    {
        if (count == 4) {
            count += In_.ReadLong();
        }
        Require(count && count <= MaxEdits);
        ui32 src = 0;
        for (ui32 i = 0; i < count; ++i) {
            const auto op = Ops[Context[Previous_]].Read(In_);
            const ui32 form = op / Widths;
            Previous_ = form;
            auto entry = ReadEntry(form, op % Widths);
            Require(entry.Keep <= base.size() - src);
            const ui32 start = src + entry.Keep;
            const ui32 next = start + entry.Drop;
            Require(next <= base.size());
            if (entry.Add > 4) {
                Require((form == Replace || form == Splice) && entry.Add <= In_.BitsLeft() / 8);
            }

            char* dst = out.AppendEdit(base.substr(src), entry.Keep, entry.Add);
            if (entry.Add && entry.Add <= 4) {
                if (form <= Word4) {
                    Require(entry.Add <= base.size() - start);
                    const ui32 n = Delta[form].Read(In_);
                    Require(n < 8 * entry.Add);
                    const ui32 zigzag = (1u << n) | In_.Get(n);
                    const ui32 old = base.size() - start >= 4
                        ? LittleToHost(ReadUnaligned<ui32>(base.data() + start))
                        : LoadSmallWord(base.data() + start, entry.Add);
                    entry.Word = old + ((zigzag >> 1) ^ (0u - (zigzag & 1)));
                } else if (form < RepeatValue) {
                    entry.Word = In_.Get(8 * entry.Add);
                }
                WriteUnaligned<ui32>(dst, HostToLittle(entry.Word));
            } else if (entry.Add) {
                ui32 pos = 0;
                for (; pos + 4 <= entry.Add; pos += 4) {
                    WriteUnaligned<ui32>(dst + pos, HostToLittle(In_.Get(32)));
                }
                if (pos < entry.Add) {
                    WriteUnaligned<ui32>(dst + pos, HostToLittle(In_.Get((entry.Add - pos) * 8)));
                }
            }
            src = next;
            Recent_.Save(entry);
        }
        In_.Finish();
        out.Append(base.substr(src));
    }

private:
    int ReadJump(bool splice)
    {
        const auto code = (splice ? JumpAdd : Jumps).Read(In_);
        if (code < 2) {
            Require(LastJump_);
            if (code) {
                LastJump_ = -LastJump_;
            }
        } else {
            const ui32 width = code == 17 ? 16 + In_.Get(4) : code - 1;
            Require(width <= 28);
            const ui32 bits = In_.Get(width);
            const int magnitude = (bits >> 1) | (1u << (width - 1));
            LastJump_ = bits & 1 ? -magnitude : magnitude;
        }
        return LastJump_;
    }

    ui32 ReadLength(bool splice)
    {
        ui32 size = (splice ? Lengths : More).Read(In_);
        if (size == 16) {
            size += In_.ReadLong();
        }
        return size + (splice ? 1 : 5);
    }

    Y_FORCE_INLINE TEntry ReadEntry(ui32 form, ui32 width)
    {
        if (form == RepeatEdit) {
            return Recent_.At(Copies.Read(In_));
        }
        const ui32 keep = width == Widths - 1 ? LargeGap + In_.ReadLong()
            : width > 1                       ? (1u << (width - 1)) | In_.Get(width - 1)
                                              : width;
        if (form == RepeatValue) {
            auto entry = Recent_.At(Words.Read(In_));
            entry.Keep = keep;
            return entry;
        }
        const int jump = form >= Move ? ReadJump(form == Splice) : 0;
        const ui32 add = form <= Word4 ? form + 1 : form == Move ? 0
                                                                 : ReadLength(form == Splice);
        Require(add <= MaxValueSize);
        return {{keep, jump + static_cast<int>(add), add}, 0};
    }

    TBitReader In_;
    TRecentEdits Recent_;
    int LastJump_ = 0;
    ui32 Previous_ = First;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::string EncodeQuick(std::string_view base, std::string_view value, ui32 maxProbes)
{
    const auto edits = FindEdits(base, value, 3, /*mergeDense*/ false, maxProbes);
    if (edits.empty()) {
        return {};
    }
    auto word = TryEncodeWord(base, value, edits);
    if (!word.empty()) {
        return word;
    }
    TQuickWriter writer(edits.size());
    ui32 dst = 0;
    ui32 src = 0;
    for (auto edit : edits) {
        src += edit.Keep;
        dst += edit.Keep;
        writer.Write(edit, base.data() + src, value.data() + dst);
        src += edit.Drop;
        dst += edit.Add;
    }
    return std::move(writer).Finish();
}

void DecodeQuick(std::string_view base, std::string_view patch, TOutput& out)
{
    Require(patch.size() > sizeof(ui64) && FrameMode(patch[0]) == EMode::Quick);
    TQuickReader reader(patch.substr(1));
    reader.Run(base, static_cast<ui8>(patch.front()) - Marker + 1, out);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
