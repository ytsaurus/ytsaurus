#include "columns.h"
#include "literals.h"

#include <google/protobuf/descriptor.h>

#include <limits>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

using google::protobuf::Descriptor;
using google::protobuf::FieldDescriptor;

constexpr ui32 MaxDepth = 32;

struct TField
{
    const char* Data;
    ui32 Tag;
    ui32 Size : 28;
    ui32 Offset : 4;

    std::string_view Wire() const
    {
        return {Data, Size};
    }

    ui32 Kind() const
    {
        return Tag & 7;
    }

    std::string_view Payload() const
    {
        return {Data + Offset, static_cast<size_t>(Size - Offset)};
    }

    ui64 Value() const
    {
        const auto bytes = Payload();
        if (Kind() != 0) {
            return LoadFixed(bytes.data(), bytes.size());
        }
        return LoadVarint(bytes);
    }
};

using TFields = TStackVec<TField, 16>;

// Preserve non-canonical encodings through the byte fallback.
Y_NO_INLINE bool ReadLong(std::string_view& bytes, ui32& result)
{
    TWireInput input(reinterpret_cast<const ui8*>(bytes.data()), bytes.size());
    ui64 value;
    if (!ReadCanonical(input, bytes, value) || value > std::numeric_limits<ui32>::max()) {
        return false;
    }
    result = value;
    bytes.remove_prefix(input.CurrentPosition());
    return true;
}

Y_FORCE_INLINE bool ReadPrefix(std::string_view& bytes, ui32& value)
{
    if (bytes.empty()) {
        return false;
    }
    const auto low = static_cast<ui8>(bytes[0]);
    if (low < 128) {
        value = low;
        bytes.remove_prefix(1);
        return true;
    }
    if (bytes.size() > 1 && static_cast<ui8>(bytes[1]) < 128) {
        const ui32 high = bytes[1];
        value = (low & 127) | (high << 7);
        bytes.remove_prefix(2);
        return high != 0;
    }
    return ReadLong(bytes, value);
}

Y_FORCE_INLINE bool ReadWireField(std::string_view& wire, TField& field)
{
    const char* start = wire.data();
    ui32 tag;
    if (!ReadPrefix(wire, tag) || !(tag >> 3)) {
        return false;
    }
    const char* payload = wire.data();
    if ((tag & 7) == 0) {
        if (!SkipNumber(wire)) {
            return false;
        }
    } else {
        ui32 size;
        switch (tag & 7) {
            case 1:
                size = 8;
                break;
            case 5:
                size = 4;
                break;
            case 2:
                if (!ReadPrefix(wire, size)) {
                    return false;
                }
                payload = wire.data();
                break;
            default:
                return false;
        }
        if (size > wire.size()) {
            return false;
        }
        wire.remove_prefix(size);
    }
    field = {start, tag, static_cast<ui32>(wire.data() - start), static_cast<ui32>(payload - start)};
    return true;
}

bool Split(std::string_view wire, TFields& fields, TWorkBudget& budget)
{
    while (!wire.empty()) {
        TField field{};
        if (!budget.Take() || !ReadWireField(wire, field)) {
            return false;
        }
        fields.push_back(field);
        if (field.Kind() == 2 && field.Tag < 16384) {
            const bool small = field.Tag < 128;
            const ui32 tagSize = small ? 1 : 2;
            const ui32 mask = small ? 255 : 65535;
            const ui32 tag = LittleToHost(ReadUnaligned<ui16>(field.Data)) & mask;
            while (wire.size() > tagSize && (LittleToHost(ReadUnaligned<ui16>(wire.data())) & mask) == tag) {
                const auto length = static_cast<ui8>(wire[tagSize]);
                if (length >= 128) {
                    break;
                }
                const auto size = tagSize + 1 + length;
                if (size > wire.size() || !budget.Take()) {
                    return false;
                }
                fields.push_back({wire.data(), field.Tag, size, tagSize + 1});
                wire.remove_prefix(size);
            }
        }
    }
    return true;
}

std::string_view RowKey(const TField& field)
{
    if (field.Kind() != 2) {
        return field.Wire();
    }
    auto bytes = field.Payload();
    TField first{};
    return ReadWireField(bytes, first) ? first.Wire() : std::string_view{};
}

enum EAction : ui32
{
    Update,
    Remove,
    Add,
    TakeFromTail,
    InsertFromPrevious,
    InsertFromCurrent,
};

struct TAction
{
    EAction Kind;
    ui32 Count;
};

TAction Insertion(const TFields& base, ui32 src, const TField& value, ui32 count)
{
    if (src && base[src - 1].Tag == value.Tag && base[src - 1].Wire() != value.Wire()) {
        return {InsertFromPrevious, count};
    }
    if (src < base.size() && base[src].Tag == value.Tag && base[src].Wire() != value.Wire()) {
        return {InsertFromCurrent, count};
    }
    return {Add, count};
}

constexpr ui32 MaxTemplateSize = 4096;

const TField* InsertionSource(const TFields& fields, ui32 src, ui32 action)
{
    if (action == InsertFromPrevious) {
        Require(src > 0);
        return &fields[src - 1];
    }
    if (action == InsertFromCurrent) {
        Require(src < fields.size());
        return &fields[src];
    }
    return nullptr;
}

struct TTail
{
    ui32 Tag = 0;
    ui32 End = 0;

    void Update(const TFields& fields, ui32 src)
    {
        if (src < fields.size() && fields[src].Tag != Tag) {
            Tag = fields[src].Tag;
            End = src + 1;
            while (End < fields.size() && fields[End].Tag == Tag) {
                ++End;
            }
        }
    }
};

TAction Choose(const TFields& base, const TFields& value, ui32 src, ui32 dst, ui32 tail)
{
    if (dst == value.size()) {
        return {Remove, static_cast<ui32>(base.size() - src)};
    }
    if (src == base.size()) {
        return Insertion(base, src, value[dst], value.size() - dst);
    }
    if (base[src].Tag < value[dst].Tag) {
        ui32 count = 1;
        while (src + count < base.size() && base[src + count].Tag < value[dst].Tag) {
            ++count;
        }
        return {Remove, count};
    }
    if (base[src].Tag > value[dst].Tag) {
        ui32 count = 1;
        while (dst + count < value.size() && value[dst + count].Tag < base[src].Tag) {
            ++count;
        }
        return Insertion(base, src, value[dst], count);
    }

    const auto tag = base[src].Tag;
    if ((src + 1 == base.size() || base[src + 1].Tag != tag) &&
        (dst + 1 == value.size() || value[dst + 1].Tag != tag)) {
        return {Update, 1};
    }
    auto before = RowKey(base[src]);
    auto after = RowKey(value[dst]);
    const bool aligned = before == after;
    if (aligned) {
        // Even equal leading fields can hide a shift in a queue of repeated keys.
        before = base[src].Wire();
        after = value[dst].Wire();
    } else {
        // Erasing an unordered row often replaces it with the last row.
        for (ui32 i = tail; i > src + 1 && tail - i < 64; --i) {
            if (base[i - 1].Tag != tag || RowKey(base[i - 1]) != after) {
                continue;
            }
            if (i > src + 2 || (dst + 1 < value.size() && base[src + 1].Tag == value[dst + 1].Tag && RowKey(base[src + 1]) == RowKey(value[dst + 1]))) {
                return {TakeFromTail, tail - i};
            }
        }
    }

    const auto match = [aligned, tag] (const TField& field, std::string_view key) {
        return field.Tag == tag && (aligned ? field.Wire() : RowKey(field)) == key;
    };
    for (ui32 i = 1; i <= (aligned ? 8u : 7u); ++i) {
        if (src + i < base.size() && match(base[src + i], after)) {
            return {Remove, i};
        }
        if (dst + i < value.size() && match(value[dst + i], before)) {
            return Insertion(base, src, value[dst], i);
        }
    }
    return {Update, 1};
}

enum EContent : ui32
{
    Message,
    Bytes,
    Varints,
    Fixed32,
    Fixed64,
};

EContent Content(const FieldDescriptor* field)
{
    if (!field) {
        return Bytes;
    }
    if (field->type() == FieldDescriptor::TYPE_MESSAGE) {
        return Message;
    }
    if (!field->is_packable()) {
        return Bytes;
    }
    switch (field->type()) {
        case FieldDescriptor::TYPE_FLOAT:
        case FieldDescriptor::TYPE_FIXED32:
        case FieldDescriptor::TYPE_SFIXED32:
            return Fixed32;
        case FieldDescriptor::TYPE_DOUBLE:
        case FieldDescriptor::TYPE_FIXED64:
        case FieldDescriptor::TYPE_SFIXED64:
            return Fixed64;
        default:
            return Varints;
    }
}

bool ValidPayload(std::string_view wire, bool message, TWorkBudget& budget)
{
    while (!wire.empty()) {
        TField field{};
        if (!budget.Take() || !(message ? ReadWireField(wire, field) : SkipNumber(wire))) {
            return false;
        }
    }
    return true;
}

// Packed varints can also occupy a multiple of four bytes. Look for wide
// integers or a strictly ordered sequence before assuming fixed-width data.
bool LooksLikePackedVarints(std::string_view bytes, TWorkBudget& budget)
{
    TWireInput input(reinterpret_cast<const ui8*>(bytes.data()), bytes.size());
    ui32 count = 0;
    ui32 wide = 0;
    ui64 previous = 0;
    bool increasing = true;
    bool decreasing = true;
    while (input.CurrentPosition() < std::ssize(bytes)) {
        const auto start = input.CurrentPosition();
        ui64 value;
        if (!budget.Take() || !ReadCanonical(input, bytes, value)) {
            return false;
        }
        wide += input.CurrentPosition() - start > 4;
        if (count) {
            increasing &= value > previous;
            decreasing &= value < previous;
        }
        previous = value;
        ++count;
    }
    return wide * 2 > count || (count >= 3 && (increasing || decreasing));
}

// LEN is ambiguous without a descriptor. Every candidate below must be
// reversible on the original wire bytes, even if its inferred type is wrong.
EContent Infer(std::string_view base, std::string_view value, TWorkBudget& budget, bool tryPacked, ui32 depth)
{
    if (base.empty() || value.empty()) {
        return Bytes;
    }
    if (ValidPayload(base, true, budget) && ValidPayload(value, true, budget)) {
        return Message;
    }
    if (!tryPacked) {
        return Bytes;
    }
    if (base.size() % 4 == 0 && value.size() % 4 == 0) {
        if (depth && base.size() >= 12 && LooksLikePackedVarints(base, budget) && ValidPayload(value, false, budget)) {
            return Varints;
        }
        return Fixed32;
    }
    if (ValidPayload(base, false, budget) && ValidPayload(value, false, budget)) {
        return Varints;
    }
    return Bytes;
}

ui32 ElementWidth(ui32 kind)
{
    return kind == Fixed64 ? 8 : kind == Fixed32 ? 4
                                                 : 0;
}

// Bits refer to occurrences in wire order, including repeated and unknown
// fields. A zero mask switches back to the full edit sequence.
struct TRow
{
    TModel<32, 64> Compact;
    TModel<2> Reuse{1, 2};
    ui32 Size = 0;
    ui64 Last = 0;

    explicit TRow(ui32 size)
        : Compact(InitialMask(size))
    {
    }

    static TModel<32, 64> InitialMask(ui32 size)
    {
        switch (size) {
            case 2:
                return {1, 5, 3, 4};
            case 3:
                return {3, 2, 24, 3, 2, 1, 7, 5};
            case 4:
                return {2, 1, 3, 12, 3, 1, 1, 1, 2, 1, 1, 1, 13, 1, 6};
            default:
                return {8, 1, 30, 2, 5, 1, 4, 3, 6, 1, 5, 2, 2, 1, 1, 1, 4, 1, 1, 1, 2, 1, 1, 2, 4};
        }
    }

    static ui64 Changes(const TFields& base, const TFields& value)
    {
        if (base.size() != value.size()) {
            return 0;
        }
        ui64 mask = 0;
        for (ui32 i = 0; i < base.size(); ++i) {
            if (base[i].Tag != value[i].Tag) {
                return 0;
            }
            mask |= static_cast<ui64>(base[i].Wire() != value[i].Wire()) << i;
        }
        return mask;
    }
};

// A longer row first learns its mask from an ordinary sequence of edits.
struct TUpdates
{
    TRow* Row = nullptr;
    ui64 Mask = 0;

    void Observe(ui32 pos, ui32 action)
    {
        if (action != Update) {
            Row = nullptr;
        } else if (Row) {
            Mask |= ui64{1} << pos;
        }
    }

    void Save(ui32 size) const
    {
        if (Row) {
            Row->Size = size;
            Row->Last = Mask;
        }
    }
};

using TKindModel = TModel<5, 384>;

struct TContext
{
    TModel<15, 8> Skip;
    TModel<6, 48> Action{108, 9, 1, 3, 4};
    TModel<2, 4> Done{2, 1};
    TModel<2, 4> ContinueRun{11, 2};
    TModel<2, 4> AtEnd{1, 14};
    std::optional<TKindModel> Kind;

    explicit TContext(bool more)
        : Skip(more ? TModel<15, 8>{12, 4, 4, 3, 2, 3, 4, 5, 7, 4, 3, 4}
                    : TModel<15, 8>{1, 1, 2, 1, 1, 3, 3, 5, 4, 5, 3, 2})
    {
    }
};

struct TStructure
{
    TColumns Columns;
    TLiteralModel Literals;
    TModel<17, 4> First{1, 4, 4, 6, 6, 6, 8, 8, 10, 22, 56, 6};
    TModel<17, 4> RootSkip{34, 7, 6, 5, 5, 4, 2, 1, 1, 2, 2, 2};
    TModel<17, 4> FirstRun{8, 2, 2, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4};
    TModel<17, 4> RunSkip{14, 3, 3, 2, 2, 2, 2, 3, 2, 2};
    TModel<5, 8> ShortSkip{10, 2, 2};
    TModel<6, 48> FirstTail{8, 27, 2};
    TModel<6, 48> NextTail{172, 36, 6, 2, 4};
    TKindModel RootKind{768};
    TModel<2, 48> Single{1, 44};
    TModel<2> TailInsert{1, 5};
    TModel<10, 16> Distance{72, 9, 7, 4, 4};
    TModel<2, 8> Unchanged{1, 3};
    TModel<2> Embedded{6, 4};
    TModel<2> Sequence{20, 1};
    TModel<13, 16> InsertCount{144, 28, 16, 8, 2};
    TModel<13> FreshCount{15, 8, 7, 6, 3, 2};
    TModel<13, 48> Length{1, 1, 10, 7, 6, 11, 5, 5, 2, 2};
    std::array<std::optional<TContext>, 64> Contexts;

    std::array<std::optional<TRow>, 64> Rows;

    template <class TStream>
    ui64 RowMask(TStream& stream, TUpdates& updates, ui32 depth, ui32 path,
        const TFields& base, const TFields* value = nullptr)
    {
        const ui32 size = base.size();
        if (!depth || size < 2 || size > 64) {
            return 0;
        }
        auto& row = Rows[((path + size * 257) * 0x9e3779b1u) >> 26];
        if (!row) {
            row.emplace(size);
        }
        if (size <= 5) {
            const auto proposed = value ? TRow::Changes(base, *value) : 0;
            return row->Compact.Subset(stream, 1u << size, proposed);
        }
        if (row->Size == size && row->Reuse.Symbol(stream, value && TRow::Changes(base, *value) == row->Last)) {
            return row->Last;
        }
        updates.Row = &*row;
        return 0;
    }

    // Hash collisions share probabilities only. Field identity comes from the base.
    TContext& Context(ui32 path, bool more = false)
    {
        auto& slot = Contexts[((path * 0x9e3779b1u) >> 27) + (more ? 32 : 0)];
        if (!slot) {
            slot.emplace(more);
        }
        return *slot;
    }

    TKindModel InitialKind(std::string_view old, bool single) const
    {
        auto input = old;
        TField field{};
        const bool first = ReadWireField(input, field);
        if (first && field.Kind() == 2 && field.Size == old.size()) {
            return {512};
        }
        if (single && old.size() % 4 == 0) {
            return {2, 1, 1, 256, 2};
        }
        if (first && (field.Size == old.size() || ReadWireField(input, field))) {
            return {24, 2, 2, 1, 1};
        }
        if (!old.empty() && (old.back() & 0x80)) {
            return {1, 16, 1, 1, 1};
        }
        return {1, 3, 16, 1, 1};
    }

    TKindModel& Kind(ui32 depth, ui32 path, std::string_view old, bool single)
    {
        if (!depth) {
            return RootKind;
        }
        auto& model = Context(path).Kind;
        if (!model) {
            model = InitialKind(old, single);
        }
        return *model;
    }

    template <class TStream>
    ui32 Skip(TStream& stream, const TFields& fields, ui32 src, ui32 depth, TContext& context, ui32 skip = 0)
    {
        const ui32 remaining = fields.size() - src;
        if (depth) {
            if (fields.size() <= 5) {
                return ShortSkip.Position(stream, remaining, skip);
            }
            return context.Skip.Position(stream, remaining, skip);
        }
        if (fields[0].Tag == fields.back().Tag) {
            return (src ? RunSkip : FirstRun).Position(stream, remaining, skip);
        }
        return (src ? RootSkip : First).Position(stream, remaining, skip);
    }

    TModel<6, 48>& Action(const TFields& fields, ui32 src, ui32 depth, bool more, TContext& context)
    {
        if (depth && fields[src].Tag == fields.back().Tag) {
            return more ? NextTail : FirstTail;
        }
        return context.Action;
    }

    TModel<2, 4>& Done(const TFields& fields, ui32 src, ui32 path, bool more)
    {
        if (src == fields.size()) {
            return Context(path, more).AtEnd;
        }
        auto& ctx = Context(Child(path, fields[src]), more);
        return src && fields[src - 1].Tag == fields[src].Tag ? ctx.ContinueRun : ctx.Done;
    }

    static ui32 Child(ui32 path, const TField& field)
    {
        return path * 31 + (field.Tag >> 3) + 3;
    }
};

std::string_view GetWireRange(const TFields& fields, ui32 first, ui32 end)
{
    if (first == end) {
        return {};
    }
    const char* start = fields[first].Data;
    const auto& last = fields[end - 1];
    return {start, static_cast<size_t>(last.Data + last.Size - start)};
}

class TFieldWriter : public TStructure
{
public:
    TFieldWriter(size_t limit, const TEncoderOptions& options)
        : Limit_(limit)
        , Options_(options)
    {
    }

    TFieldPatch Run(std::string_view base, std::string_view value)
    {
        if (!WriteMessage(base, value, Options_.Descriptor, 0, 0)) {
            return {};
        }
        return {std::move(Out_).Finish(), FixedArrays_};
    }

private:
    bool WriteBytes(std::string_view bytes, std::string_view old = {})
    {
        if (old.size() >= 8) {
            auto patch = Out_.Fork();
            auto flag = Embedded;
            flag.Symbol(patch, 1);
            const auto limit = std::min(bytes.size() + 5, Limit_ + 2);
            if (EncodeEmbedded(old, bytes, limit, patch, Options_.MaxMatchProbes)) {
                if (bytes.size() <= 512) {
                    auto plain = Out_.Fork();
                    auto length = Length;
                    auto literals = Literals;
                    auto raw = Embedded;
                    raw.Symbol(plain, 0);
                    length.Integer(plain, bytes.size());
                    literals.Write(plain, bytes);
                    if (!patch.ShorterThan(plain)) {
                        Out_.Commit(plain);
                        Embedded = raw;
                        Length = length;
                        Literals = literals;
                        return true;
                    }
                }
                if (bytes.size() <= 512 || patch.Size() <= bytes.size()) {
                    Out_.Commit(patch);
                    Embedded = flag;
                    return true;
                }
            }
            Embedded.Symbol(Out_, 0);
        }
        if (Out_.Size() + bytes.size() >= Limit_ && !Literals.CanPack(bytes.size())) {
            return false;
        }
        Length.Integer(Out_, bytes.size());
        Literals.Write(Out_, bytes);
        return true;
    }

    bool WriteField(const TField& base, const TField& value, const Descriptor* message, ui32 depth, ui32 path, bool single = false)
    {
        Y_ASSERT(base.Tag == value.Tag && base.Wire() != value.Wire());
        const auto old = base.Payload();
        const auto next = value.Payload();
        if (base.Kind() != 2) {
            Columns.WriteNumber(Out_, base.Value(), value.Value(), base.Kind() ? old.size() : 0);
            return true;
        }

        const auto* field = message ? message->FindFieldByNumber(base.Tag >> 3) : nullptr;
        auto kind = Content(field);
        if (kind == Bytes && (!field || (old.size() >= 8 && next.size() >= 8))) {
            // Unknown fields can be new packed arrays. A nested message inferred
            // inside a declared bytes field has no such schema information.
            kind = Infer(old, next, Probes_, !Options_.Descriptor || (message && !field), depth);
        }
        Kind(depth, path, old, single).Symbol(Out_, kind);
        if (kind == Message) {
            const auto* nested = field && field->type() == FieldDescriptor::TYPE_MESSAGE ? field->message_type() : nullptr;
            return WriteMessage(old, next, nested, depth + 1, path);
        }
        if (kind == Bytes) {
            return WriteBytes(next, old);
        }
        FixedArrays_ += kind == Fixed32 || kind == Fixed64;
        return Columns.WriteArray(Out_, old, next, ElementWidth(kind));
    }

    bool WriteInsertion(const TField* source, const TFields& fields, ui32& dst, ui32 count,
        const Descriptor* message, ui32 depth, ui32 path)
    {
        const auto follows = [] (const TField& a, const TField& b) {
            return a.Tag == b.Tag && a.Size <= MaxTemplateSize && a.Wire() != b.Wire();
        };
        const auto* begin = &fields[dst];
        ui32 size = 1;
        while (size < count && follows(begin[size - 1], begin[size])) {
            ++size;
        }
        if (!source && !Sequence.Symbol(Out_, size > 1)) {
            while (size < count && (size + 1 == count || !follows(begin[size], begin[size + 1]))) {
                ++size;
            }
            dst += size;
            return WriteBytes(GetWireRange(fields, dst - size, dst));
        }

        if (source) {
            InsertCount.Integer(Out_, size - 1);
        } else {
            FreshCount.Integer(Out_, size - 2);
        }
        for (ui32 i = 0; i < size; ++i) {
            const auto& field = fields[dst++];
            if (source ? !WriteField(*source, field, message, depth, Child(path, field)) : !WriteBytes(field.Wire())) {
                return false;
            }
            source = &field;
        }
        return true;
    }

    bool WriteMessage(std::string_view base, std::string_view value, const Descriptor* message, ui32 depth, ui32 path)
    {
        TFields before;
        TFields after;
        if (depth > MaxDepth || !Split(base, before, Columns.Budget) || !Split(value, after, Columns.Budget)) {
            return false;
        }

        if (depth && before.size() == 1 && Single.Symbol(Out_, after.size() == 1 && before[0].Tag == after[0].Tag)) {
            return WriteField(before[0], after[0], message, depth, Child(path, before[0]), true);
        }

        TUpdates updates;
        if (auto mask = RowMask(Out_, updates, depth, path, before, &after)) {
            for (; mask; mask &= mask - 1) {
                const ui32 i = std::countr_zero(mask);
                if (!Columns.Budget.Take() || !WriteField(before[i], after[i], message, depth, Child(path, before[i]))) {
                    return false;
                }
            }
            return true;
        }

        ui32 src = 0;
        ui32 dst = 0;
        TTail tail;
        bool more = false;
        do {
            if (Out_.Size() >= Limit_ || !Columns.Budget.Take()) {
                return false;
            }
            auto& model = Context(path, more);
            ui32 skip = 0;
            while (src + skip < before.size() && dst + skip < after.size() &&
                before[src + skip].Wire() == after[dst + skip].Wire()) {
                ++skip;
            }
            if (src < before.size()) {
                Skip(Out_, before, src, depth, model, skip);
            }
            src += skip;
            dst += skip;

            tail.Update(before, src);
            const auto [action, count] = Choose(before, after, src, dst, tail.End);
            if (src < before.size()) {
                Action(before, src, depth, more, model).Symbol(Out_, action);
            } else if (src) {
                TailInsert.Symbol(Out_, action == InsertFromPrevious);
            }
            updates.Observe(src, action);
            if (action == Remove) {
                Columns.Delete.Integer(Out_, count - 1);
                src += count;
            } else if (action != Update && action != TakeFromTail) {
                if (!WriteInsertion(InsertionSource(before, src, action), after, dst, count, message, depth, path)) {
                    return false;
                }
            } else {
                ui32 from = src;
                if (action == TakeFromTail) {
                    Distance.Integer(Out_, count);
                    tail.End -= count + 1;
                    from = tail.End;
                }
                const auto& original = before[from];
                const bool copy = action == TakeFromTail && Unchanged.Symbol(Out_, original.Wire() == after[dst].Wire());
                if (!copy && !WriteField(original, after[dst], message, depth, Child(path, original))) {
                    return false;
                }
                ++src;
                ++dst;
            }
            const bool done = GetWireRange(before, src, before.size()) == GetWireRange(after, dst, after.size());
            Done(before, src, path, more).Symbol(Out_, done);
            more = true;
            if (done) {
                updates.Save(before.size());
                return true;
            }
        } while (true);
    }

    TWorkBudget Probes_;
    TRangeWriter Out_{EMode::Fields};
    const size_t Limit_;
    const TEncoderOptions& Options_;
    ui32 FixedArrays_ = 0;
};

class TFieldReader : public TStructure
{
public:
    TFieldReader(std::string_view frame, TOutput& out)
        : In_(frame)
        , Out_(out)
    {
    }

    void Run(std::string_view base)
    {
        ReadMessage(base, 0, 0);
        In_.Finish();
    }

private:
    void ReadBytes(std::string_view old = {})
    {
        if (old.size() >= 8 && Embedded.Symbol(In_)) {
            DecodeEmbedded(old, In_, Out_);
            return;
        }
        const ui32 size = Length.Integer(In_);
        Require(size <= MaxValueSize);
        Literals.Read(In_, Out_, size);
    }

    void ReadField(const TField& field, ui32 depth, ui32 path, bool single = false)
    {
        const auto old = field.Payload();
        if (field.Kind() != 2) {
            Out_.Append(field.Wire().substr(0, field.Offset));
            Columns.ReadNumber(In_, Out_, field.Value(), field.Kind() ? old.size() : 0);
            return;
        }

        AppendNumber(Out_, field.Tag, 0);
        const auto length = Out_.BeginLength();
        const auto kind = Kind(depth, path, old, single).Symbol(In_);
        if (kind == Message) {
            ReadMessage(old, depth + 1, path);
        } else if (kind == Bytes) {
            ReadBytes(old);
        } else {
            Columns.ReadArray(In_, Out_, old, ElementWidth(kind));
        }
        Out_.EndLength(length);
    }

    void ReadInsertion(const TField* source, ui32 depth, ui32 path)
    {
        if (!source && !Sequence.Symbol(In_)) {
            ReadBytes();
            return;
        }
        const ui32 count = source ? InsertCount.Integer(In_) + 1 : FreshCount.Integer(In_) + 2;
        Require(Columns.Budget.Take(count - 1));

        std::string bytes;
        TField previous{};
        for (ui32 i = 0; i < count; ++i) {
            const auto start = Out_.Size();
            if (source) {
                ReadField(*source, depth, Child(path, *source));
            } else {
                ReadBytes();
            }
            if (i + 1 < count) {
                const auto row = Out_.Slice(start);
                Require(row.size() <= MaxTemplateSize);
                bytes.assign(row);
                std::string_view input = bytes;
                Require(ReadWireField(input, previous) && previous.Size == bytes.size());
                source = &previous;
            }
        }
    }

    void ReadMessage(std::string_view base, ui32 depth, ui32 path)
    {
        TFields fields;
        Require(depth <= MaxDepth && Split(base, fields, Columns.Budget));
        if (depth && fields.size() == 1 && Single.Symbol(In_)) {
            ReadField(fields[0], depth, Child(path, fields[0]), true);
            return;
        }

        TUpdates updates;
        if (auto mask = RowMask(In_, updates, depth, path, fields)) {
            ui32 pos = 0;
            for (; mask; mask &= mask - 1) {
                Require(Columns.Budget.Take());
                const ui32 i = std::countr_zero(mask);
                Out_.Append(GetWireRange(fields, pos, i));
                ReadField(fields[i], depth, Child(path, fields[i]));
                pos = i + 1;
            }
            Out_.Append(GetWireRange(fields, pos, fields.size()));
            return;
        }

        ui32 src = 0;
        TTail tail;
        bool more = false;
        do {
            Require(Columns.Budget.Take());
            auto& model = Context(path, more);
            if (src < fields.size()) {
                const ui32 skip = Skip(In_, fields, src, depth, model);
                Require(skip <= fields.size() - src);
                Out_.Append(GetWireRange(fields, src, src + skip));
                src += skip;
            }

            tail.Update(fields, src);
            const auto action = src < fields.size() ? Action(fields, src, depth, more, model).Symbol(In_)
                : src && TailInsert.Symbol(In_)     ? InsertFromPrevious
                                                    : Add;
            updates.Observe(src, action);
            if (action == Remove) {
                const ui32 count = Columns.Delete.Integer(In_) + 1;
                Require(count <= fields.size() - src);
                src += count;
            } else if (action != Update && action != TakeFromTail) {
                ReadInsertion(InsertionSource(fields, src, action), depth, path);
            } else {
                ui32 from = src;
                if (action == TakeFromTail) {
                    const ui32 distance = Distance.Integer(In_);
                    Require(distance < tail.End && tail.End - distance > src + 1);
                    tail.End -= distance + 1;
                    from = tail.End;
                }

                const auto& field = fields[from];
                if (action == TakeFromTail && Unchanged.Symbol(In_)) {
                    Out_.Append(field.Wire());
                } else {
                    ReadField(field, depth, Child(path, field));
                }
                ++src;
            }
            if (Done(fields, src, path, more).Symbol(In_)) {
                updates.Save(fields.size());
                Out_.Append(GetWireRange(fields, src, fields.size()));
                return;
            }
            more = true;
        } while (true);
    }

    TRangeReader In_;
    TOutput& Out_;
};

// Project one fixed-width cell per row. The same rule works for an
// unpacked fixed32 and the first fixed32 in a length-delimited row.
const char* ColumnWord(const TField& field)
{
    if (field.Kind() == 5) {
        return field.Payload().data();
    }
    if (field.Kind() == 2) {
        auto row = field.Payload();
        TField cell{};
        while (ReadWireField(row, cell)) {
            if (cell.Kind() == 5) {
                return cell.Payload().data();
            }
        }
    }
    return nullptr;
}

constexpr ui32 MaxRows = 32;

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

bool HasColumns(std::string_view wire, const Descriptor* descriptor)
{
    if (!descriptor) {
        return false;
    }
    ui32 last = 0;
    for (ui32 i = 0; i < 256 && !wire.empty(); ++i) {
        TField row{};
        if (!ReadWireField(wire, row)) {
            return false;
        }
        if (row.Tag == last || row.Kind() != 2) {
            continue;
        }
        last = row.Tag;
        const auto* field = descriptor->FindFieldByNumber(row.Tag >> 3);
        if (!field || !field->is_repeated() || field->type() != FieldDescriptor::TYPE_MESSAGE) {
            continue;
        }
        const auto* nested = field->message_type();
        ui32 arrays = 0;
        bool children = false;
        for (int j = 0; j < nested->field_count(); ++j) {
            const auto* child = nested->field(j);
            arrays += child->is_packed();
            children |= child->is_repeated() && child->type() == FieldDescriptor::TYPE_MESSAGE;
        }
        if (arrays >= 2 && children) {
            return true;
        }
    }
    return false;
}

std::string EncodeColumn(std::string_view base, std::string_view value)
{
    Y_ASSERT(base.size() == value.size());
    auto input = base;
    ui32 count = 0;
    ui32 mask = 0;
    ui32 result = 0;
    ui32 increment = 0;
    while (!input.empty()) {
        TField row{};
        const auto start = base.size() - input.size();
        if (count == MaxRows || !ReadWireField(input, row)) {
            return {};
        }
        const auto next = value.substr(start, row.Wire().size());
        const ui32 bit = 1u << count++;
        if (next == row.Wire()) {
            continue;
        }

        const auto* word = ColumnWord(row);
        if (!word) {
            return {};
        }
        const size_t pos = word - row.Wire().data();
        if (row.Wire().substr(0, pos) != next.substr(0, pos) || row.Wire().substr(pos + 4) != next.substr(pos + 4)) {
            return {};
        }
        const ui32 number = LoadFixed(next.data() + pos, 4);
        if (!mask) {
            result = number;
            increment = result - static_cast<ui32>(LoadFixed(word, 4));
        } else if (number != result) {
            return {};
        }
        mask |= bit;
    }
    if (!mask) {
        return {};
    }
    const ui64 code = increment - 1;
    if (std::has_single_bit(mask)) {
        return EncodeCode(EMode::Row, code * count + std::countr_zero(mask));
    }
    if (std::bit_width(code) + count > 60) {
        return {};
    }
    return EncodeCode(EMode::Broadcast, (code << count) | mask);
}

void DecodeColumn(std::string_view base, std::string_view frame, TOutput& out)
{
    TFields rows;
    TWorkBudget limit(MaxRows);
    Require(Split(base, rows, limit) && !rows.empty());
    const auto mode = FrameMode(frame.front());
    const ui64 code = DecodeCode(mode, frame);
    const ui32 count = rows.size();
    const bool single = mode == EMode::Row;
    const ui64 delta = single ? code / count : code >> count;
    ui32 mask = single ? 1u << (code % count) : code & ((ui64{1} << count) - 1);
    Require(delta < std::numeric_limits<ui32>::max() && mask && std::has_single_bit(mask) == single);

    out.ValidateSpace(base.size());
    out.Reserve(base.size());
    size_t pos = 0;
    ui32 result = 0;
    for (; mask; mask &= mask - 1) {
        const char* word = ColumnWord(rows[std::countr_zero(mask)]);
        Require(word);
        const size_t offset = word - base.data();
        if (!pos) {
            result = LoadFixed(word, 4) + delta + 1;
        }
        out.Append(base.substr(pos, offset - pos));
        AppendNumber(out, result, 4);
        pos = offset + 4;
    }
    out.Append(base.substr(pos));
}

TFieldPatch EncodeFields(
    std::string_view base,
    std::string_view value,
    size_t limit,
    const TEncoderOptions& options)
{
    return TFieldWriter(limit, options).Run(base, value);
}

void DecodeFields(std::string_view base, std::string_view frame, TOutput& out)
{
    TFieldReader(frame, out).Run(base);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
