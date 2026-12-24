#include "codec.h"

#include <library/cpp/yt/coding/varint.h>

#include <library/cpp/yt/error/error.h>

#include <library/cpp/yt/farmhash/farm_hash.h>

#include <library/cpp/yt/misc/enum.h>

#include <util/generic/buffer.h>
#include <util/generic/string.h>

#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <iterator>
#include <limits>
#include <memory>
#include <vector>

namespace NYT::NFleaDelta {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui8 PatchVersion = 1;
constexpr size_t ChecksumSize = sizeof(ui64);
constexpr size_t FrameOverhead = 1 + ChecksumSize;
constexpr ssize_t MinMatch = sizeof(ui32);
constexpr ssize_t ExtendedLength = 7;

DEFINE_ENUM_WITH_UNDERLYING_TYPE(ECopy, ui8,
    ((Tail)    (0))
    ((Aligned) (1))
    ((Base)    (2))
    ((Output)  (3))
);

void Append(std::string* output, char byte)
{
    output->push_back(byte);
}

void Append(TBuffer* output, char byte)
{
    output->Append(byte);
}

void Append(std::string* output, std::string_view bytes)
{
    output->append(bytes);
}

void Append(TBuffer* output, std::string_view bytes)
{
    if (!bytes.empty()) {
        output->Append(bytes.data(), bytes.size());
    }
}

void Resize(std::string* output, size_t size)
{
    ResizeUninitialized(*output, size);
}

void Resize(TBuffer* output, size_t size)
{
    output->Resize(size);
}

////////////////////////////////////////////////////////////////////////////////

void WriteSize(auto* patch, size_t size)
{
    if (size < 0x80) {
        Append(patch, static_cast<char>(size));
        return;
    }

    char bytes[MaxVarUint64Size];
    int length = WriteVarUint64(bytes, size);
    Append(patch, std::string_view(bytes, length));
}

size_t ReadSize(std::string_view* patch)
{
    size_t result = 0;
    for (int shift = 0; shift < std::numeric_limits<size_t>::digits && !patch->empty(); shift += 7) {
        auto byte = static_cast<ui8>(patch->front());
        patch->remove_prefix(1);
        // Reject overflow, a continuation in the last byte and overlong encodings.
        if (byte > (std::numeric_limits<size_t>::max() >> shift) || (shift != 0 && byte == 0)) {
            break;
        }

        result |= static_cast<size_t>(byte & 0x7f) << shift;

        if (byte < 0x80) {
            return result;
        }
    }

    THROW_ERROR_EXCEPTION("Malformed FleaDelta varint");
}

ssize_t ComputeCommonPrefixLength(std::string_view lhs, std::string_view rhs)
{
    constexpr ssize_t WordSize = sizeof(ui64);
    auto limit = std::min(std::ssize(lhs), std::ssize(rhs));
    ssize_t length = 0;
    while (length + WordSize <= limit) {
        auto diff = ReadUnaligned<ui64>(lhs.data() + length) ^ ReadUnaligned<ui64>(rhs.data() + length);
        if (diff != 0) {
            return length + std::countr_zero(LittleToHost(diff)) / 8;
        }

        length += WordSize;
    }

    while (length < limit && lhs[length] == rhs[length]) {
        ++length;
    }

    return length;
}

bool IsSingleReplacement(std::string_view base, std::string_view value)
{
    if (std::min(std::ssize(base), std::ssize(value)) <= MinMatch) {
        return !base.empty() && base.size() == value.size() && base.substr(1) == value.substr(1);
    }

    return ReadUnaligned<ui32>(base.data() + 1) == ReadUnaligned<ui32>(value.data() + 1);
}

////////////////////////////////////////////////////////////////////////////////

struct TMatch
{
    ECopy Kind = ECopy::Tail;
    ssize_t Length = 0;
    size_t Address = 0;
    ssize_t Cost = 0;

    ssize_t ComputeSavings() const
    {
        return Length - Cost;
    }
};

class TMatchIndex
{
public:
    TMatchIndex(std::string_view base, std::string_view value, int maxProbes)
        : Base_(base)
        , Value_(value)
        , MaxProbes_(maxProbes)
        , Bits_(std::clamp<int>(std::bit_width(std::max(base.size(), value.size())) - 1, 6, 16))
        , Stride_(std::max<ssize_t>(3, 1 + std::ssize(base) / MaxLinks))
        , Links_(std::make_unique_for_overwrite<ui32[]>(std::ssize(base) / Stride_ + 1))
        , Buckets_(1 << Bits_)
    {
        // Store one-based indices so a zero-initialized bucket is empty.
        for (ssize_t pos = 0, index = 0; pos + MinMatch <= std::ssize(base); pos += Stride_, ++index) {
            auto& head = GetBucket(base.data() + pos).Base;
            Links_[index] = head;
            head = index + 1;
        }
    }

    void AddLiteral(ssize_t pos)
    {
        GetBucket(Value_.data() + pos).Output = pos + 1;
    }

    TMatch Find(ssize_t pos, ssize_t predicted)
    {
        TMatch best;
        auto target = Value_.substr(pos);
        auto word = ReadUnaligned<ui32>(target.data());
        auto probe = [&] (std::string_view source, ssize_t from, ECopy kind, size_t address) {
            if (from + MinMatch > std::ssize(source) || ReadUnaligned<ui32>(source.data() + from) != word) {
                return;
            }

            auto length = MinMatch + ComputeCommonPrefixLength(source.substr(from + MinMatch), target.substr(MinMatch));
            ssize_t cost = kind == ECopy::Aligned ? 0 : (std::bit_width(address | size_t{1}) + 6) / 7;
            if (length >= cost + 3 && length > cost + best.ComputeSavings()) {
                best = {
                    .Kind = kind,
                    .Length = length,
                    .Address = address,
                    .Cost = cost,
                };
            }
        };

        probe(Base_, predicted, ECopy::Aligned, /*address*/ 0);
        const auto& bucket = GetBucket(target.data());
        auto link = bucket.Base;
        for (int count = 0; link && count < MaxProbes_ && best.Length < std::ssize(target); ++count) {
            ssize_t from = (link - 1) * Stride_;
            if (from != predicted) {
                probe(Base_, from, ECopy::Base, EncodeOffset(from, predicted));
            }

            link = Links_[link - 1];
        }

        if (bucket.Output) {
            probe(Value_, bucket.Output - 1, ECopy::Output, pos - bucket.Output);
        }

        return best;
    }

private:
    struct TBucket
    {
        ui32 Base = 0;
        ui32 Output = 0;
    };

    static constexpr ssize_t MaxLinks = 1 << 20;

    const std::string_view Base_;
    const std::string_view Value_;
    const int MaxProbes_;
    const int Bits_;
    const ssize_t Stride_;
    const std::unique_ptr<ui32[]> Links_;

    std::vector<TBucket> Buckets_;

    static size_t EncodeOffset(ssize_t position, ssize_t predicted)
    {
        return position >= predicted ? 2 * (position - predicted) : 2 * (predicted - position) - 1;
    }

    TBucket& GetBucket(const char* data)
    {
        auto hash = LittleToHost(ReadUnaligned<ui32>(data)) * 0x9e3779b9U;
        return Buckets_[hash >> (32 - Bits_)];
    }
};

void WriteMatch(auto* patch, std::string_view literal, const TMatch& match)
{
    auto length = match.Length - MinMatch;
    auto token = (static_cast<ui8>(match.Kind) << 6) |
        (std::min(std::ssize(literal), ExtendedLength) << 3) |
        std::min(length, ExtendedLength);
    Append(patch, static_cast<char>(token));
    if (std::ssize(literal) >= ExtendedLength) {
        WriteSize(patch, std::ssize(literal) - ExtendedLength);
    }

    if (length >= ExtendedLength) {
        WriteSize(patch, length - ExtendedLength);
    }

    if (match.Kind != ECopy::Aligned) {
        WriteSize(patch, match.Address);
    }

    Append(patch, literal);
}

size_t DecodeOffset(size_t predicted, size_t offset)
{
    if (offset & 1) {
        auto distance = (offset >> 1) + 1;
        if (distance > predicted) {
            THROW_ERROR_EXCEPTION("FleaDelta copy precedes the base");
        }

        return predicted - distance;
    }

    return predicted + (offset >> 1);
}

void WriteBlocks(auto* patch, std::string_view base, std::string_view value, ssize_t start, int maxProbes)
{
    ssize_t literal = start;
    ssize_t cursor = start;
    if (std::ssize(value) - start >= 2 * MinMatch) {
        TMatchIndex index(base, value, maxProbes);
        for (ssize_t pos = start; pos + MinMatch <= std::ssize(value);) {
            ssize_t predicted = cursor + (pos - literal);
            auto best = index.Find(pos, predicted);
            if (!best.Length) {
                index.AddLiteral(pos++);
                continue;
            }

            // A short match can hide a longer one just beyond a field boundary.
            for (int step = 1; step <= 2 && best.Length <= 20 && pos + step + MinMatch <= std::ssize(value); ++step) {
                auto next = index.Find(pos + step, predicted + step);
                if (next.ComputeSavings() > best.ComputeSavings() + step) {
                    pos += step;
                    predicted += step;
                    best = next;
                    break;
                }
            }

            // The index samples the base. Recover bytes before a sampled match
            // by moving both endpoints back, keeping the relative offset intact.
            if (best.Kind == ECopy::Base) {
                ssize_t from = DecodeOffset(predicted, best.Address);
                while (pos > literal && from > 0 && base[from - 1] == value[pos - 1]) {
                    --pos;
                    --from;
                    --predicted;
                    ++best.Length;
                }
            }

            WriteMatch(patch, value.substr(literal, pos - literal), best);
            cursor = DecodeOffset(predicted, best.Kind == ECopy::Base ? best.Address : 0);
            cursor += best.Length;
            pos += best.Length;
            literal = pos;
        }
    }

    if (literal < std::ssize(value) || literal == start) {
        Append(patch, 0);
        Append(patch, value.substr(literal));
    }
}

////////////////////////////////////////////////////////////////////////////////

size_t ReadLength(std::string_view* patch, size_t code, size_t minimum, size_t limit)
{
    size_t length = minimum + code;
    auto extra = code == ExtendedLength ? ReadSize(patch) : 0;
    if (length > limit || extra > limit - length) {
        THROW_ERROR_EXCEPTION("FleaDelta length exceeds the size limit")
            .With("remaining_size", limit);
    }

    return length + extra;
}

void CopyOutput(char* result, size_t size, size_t address, size_t length)
{
    size_t start = size - address - 1;
    if (address == 0) {
        std::memset(result + size, result[start], length);
        return;
    }

    // A copy may overlap its destination. Each step doubles the available prefix.
    while (length > 0) {
        size_t count = std::min(length, size - start);
        std::memcpy(result + size, result + start, count);
        size += count;
        length -= count;
    }
}

// Use the same parser to measure the output and to materialize it.
size_t DecodeInstructions(std::string_view base, std::string_view patch, size_t limit, char* result)
{
    size_t size = 0;
    auto append = [&] (std::string_view bytes) {
        if (bytes.size() > limit - size) {
            THROW_ERROR_EXCEPTION("FleaDelta result exceeds the size limit")
                .With("limit", limit);
        }

        if (result && !bytes.empty()) {
            std::memcpy(result + size, bytes.data(), bytes.size());
        }

        size += bytes.size();
    };

    while (true) {
        if (patch.empty()) {
            append(base.substr(size));
            return size;
        }

        auto tag = ReadSize(&patch);
        size_t keep = tag >> 1;
        if (keep > base.size() - size) {
            THROW_ERROR_EXCEPTION("Invalid FleaDelta prefix");
        }

        append(base.substr(size, keep));

        if (tag & 1) {
            break;
        }

        if (patch.empty() || size == base.size()) {
            THROW_ERROR_EXCEPTION("Invalid FleaDelta replacement");
        }

        append(patch.substr(0, 1));
        patch.remove_prefix(1);
    }

    if (patch.empty()) {
        THROW_ERROR_EXCEPTION("Missing FleaDelta block");
    }

    size_t cursor = size;
    while (!patch.empty()) {
        auto token = static_cast<ui8>(patch.front());
        patch.remove_prefix(1);
        auto kind = static_cast<ECopy>(token >> 6);
        if (kind == ECopy::Tail) {
            if (token != 0 || (patch.empty() && cursor >= base.size())) {
                THROW_ERROR_EXCEPTION("Invalid FleaDelta tail");
            }

            append(patch);
            break;
        }

        size_t remaining = limit - size;
        auto literal = ReadLength(&patch, (token >> 3) & 7, /*minimum*/ 0, remaining);
        auto length = ReadLength(&patch, token & 7, MinMatch, remaining - literal);
        auto address = kind == ECopy::Aligned ? 0 : ReadSize(&patch);
        if (literal > patch.size()) {
            THROW_ERROR_EXCEPTION("Truncated FleaDelta literal");
        }

        append(patch.substr(0, literal));
        patch.remove_prefix(literal);
        cursor += literal;

        if (kind == ECopy::Output) {
            if (address >= size) {
                THROW_ERROR_EXCEPTION("FleaDelta copy precedes the output");
            }

            if (result) {
                CopyOutput(result, size, address, length);
            }

            size += length;
        } else {
            cursor = DecodeOffset(cursor, address);
            if (cursor > base.size() || length > base.size() - cursor) {
                THROW_ERROR_EXCEPTION("FleaDelta match exceeds the base");
            }

            append(base.substr(cursor, length));
        }

        cursor += length;
    }

    return size;
}

ui64 ComputeChecksum(std::string_view base, std::string_view frame)
{
    return FarmFingerprint(
        FarmFingerprint(base.data(), base.size()),
        FarmFingerprint(frame.data(), frame.size()));
}

////////////////////////////////////////////////////////////////////////////////

void DoComputePatch(
    std::string_view base,
    std::string_view value,
    auto* patch,
    const TEncoderOptions& options)
{
    if (std::max(base.size(), value.size()) > MaxValueSize) {
        THROW_ERROR_EXCEPTION("FleaDelta input is too large")
            .With("base_size", base.size())
            .With("value_size", value.size())
            .With("limit", MaxValueSize);
    }

    if (options.MaxMatchProbes < 1 || options.MaxMatchProbes > 256) {
        THROW_ERROR_EXCEPTION("Invalid FleaDelta match search depth %v, expected 1 to 256",
            options.MaxMatchProbes);
    }

    Append(patch, static_cast<char>(PatchVersion));
    ssize_t pos = 0;
    while (true) {
        auto keep = ComputeCommonPrefixLength(base.substr(pos), value.substr(pos));
        pos += keep;

        if (pos == std::ssize(base) && pos == std::ssize(value)) {
            if (patch->size() == 1) {
                Resize(patch, 0);
                return;
            }

            break;
        }

        if (IsSingleReplacement(base.substr(pos), value.substr(pos))) {
            WriteSize(patch, 2 * keep);
            Append(patch, value[pos++]);
        } else {
            WriteSize(patch, 2 * keep + 1);
            WriteBlocks(patch, base, value, pos, options.MaxMatchProbes);
            break;
        }
    }

    if (patch->size() > 1 + value.size() + 2) {
        Resize(patch, 1);
        Append(patch, std::string_view("\x01\x00", 2));
        Append(patch, value);
    }

    auto checksum = HostToLittle(ComputeChecksum(base, {patch->data(), patch->size()}));
    Append(patch, std::string_view(reinterpret_cast<const char*>(&checksum), sizeof(checksum)));
}

void DoApplyPatch(
    std::string_view base,
    std::optional<std::string_view> patch,
    size_t maxDecodedSize,
    auto* result)
{
    if (base.size() > MaxValueSize) {
        THROW_ERROR_EXCEPTION("FleaDelta base is too large")
            .With("base_size", base.size())
            .With("limit", MaxValueSize);
    }

    size_t limit = std::min(maxDecodedSize, MaxValueSize);
    if (!patch) {
        if (base.size() > limit) {
            THROW_ERROR_EXCEPTION("FleaDelta result exceeds the size limit")
                .With("limit", limit);
        }

        Resize(result, 0);
        Append(result, base);
        return;
    }

    auto frame = *patch;
    if (frame.empty()) {
        THROW_ERROR_EXCEPTION("Missing FleaDelta version");
    }

    auto version = static_cast<ui8>(frame.front());
    if (version != PatchVersion) {
        THROW_ERROR_EXCEPTION("Unsupported FleaDelta version %v",
            static_cast<int>(version));
    }

    // A literal tail costs two bytes. Never scan a frame larger than a valid encoding.
    if (frame.size() < FrameOverhead + 2 || frame.size() > FrameOverhead + limit + 2) {
        THROW_ERROR_EXCEPTION("Invalid FleaDelta frame length %v",
            frame.size())
            .With("decoded_size_limit", limit);
    }

    auto checksum = LittleToHost(ReadUnaligned<ui64>(frame.data() + frame.size() - ChecksumSize));
    frame.remove_suffix(ChecksumSize);
    if (checksum != ComputeChecksum(base, frame)) {
        THROW_ERROR_EXCEPTION("FleaDelta checksum mismatch");
    }

    auto instructions = frame.substr(1);

    // Check all commands, including overlapping copies, before allocating the output.
    size_t size = DecodeInstructions(base, instructions, limit, /*result*/ nullptr);
    if (instructions.size() > size + 2) {
        THROW_ERROR_EXCEPTION("FleaDelta payload exceeds the literal bound");
    }

    Resize(result, size);
    DecodeInstructions(base, instructions, size, result->data());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::optional<std::string> ComputePatch(
    std::string_view base,
    std::string_view value,
    const TEncoderOptions& options)
{
    std::string patch;
    DoComputePatch(base, value, &patch, options);
    if (patch.empty()) {
        return std::nullopt;
    }

    return patch;
}

void ComputePatchToBuffer(
    std::string_view base,
    std::string_view value,
    TBuffer* patch,
    const TEncoderOptions& options)
{
    patch->Clear();
    patch->Reserve(FrameOverhead + 2);
    DoComputePatch(base, value, patch, options);
}

std::string ApplyPatch(
    std::string_view base,
    std::optional<std::string_view> patch,
    size_t maxDecodedSize)
{
    std::string result;
    DoApplyPatch(base, patch, maxDecodedSize, &result);
    return result;
}

void ApplyPatchToBuffer(
    std::string_view base,
    std::optional<std::string_view> patch,
    TBuffer* result,
    size_t maxDecodedSize)
{
    DoApplyPatch(base, patch, maxDecodedSize, result);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta
