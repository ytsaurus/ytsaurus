#include "codec.h"
#include "match.h"
#include "output.h"
#include "private.h"

// Prefetch further ahead when hashing cold bases on the SSE2 path.
#define XXH_INLINE_ALL
#define XXH_PREFETCH_DIST 768
#include <contrib/libs/xxhash/xxhash.h>

#include <util/generic/buffer.h>
#include <util/generic/string.h>

#include <util/system/byteorder.h>
#include <util/system/cpu_id.h>
#include <util/system/unaligned_mem.h>

#include <type_traits>

namespace NYT::NFleaDelta {

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

#if defined(__clang__) && defined(__x86_64__)
ui64 ChecksumAVX2(std::string_view base, std::string_view frame, ui64 frameSeed);
#endif

ui64 ComputeChecksum(std::string_view base, std::string_view frame)
{
#if defined(__clang__) && defined(__x86_64__)
    if (NX86::CachedHaveAVX2()) {
        return ChecksumAVX2(base, frame, FrameSeed);
    }
#endif
    const ui64 seed = XXH3_64bits(base.data(), base.size());
    return XXH3_64bits_withSeed(frame.data(), frame.size(), seed ^ FrameSeed);
}

} // namespace NDetail

namespace {

////////////////////////////////////////////////////////////////////////////////

using NDetail::EMode;
using NDetail::FrameMode;

constexpr char PatchVersion = 1;
constexpr size_t ChecksumSize = sizeof(ui64);
constexpr size_t FrameOverhead = 2 + ChecksumSize;

void ValidateValueSize(size_t size)
{
    THROW_ERROR_EXCEPTION_IF(size > MaxValueSize, "FleaDelta value is too large")
        .With("size", size)
        .With("limit", MaxValueSize);
}

// A single repeated-byte insertion. The base fixes the number of possible offsets.
std::string EncodeRun(std::string_view base, std::string_view value)
{
    const ui64 count = value.size() - base.size();
    const auto offset = NDetail::CommonPrefix(base, value);
    const auto run = value.substr(offset, count);
    if (run.front() != run.back() ||
        run.substr(1) != run.substr(0, count - 1) ||
        base.substr(offset) != value.substr(offset + count))
    {
        return {};
    }
    auto body = NDetail::EncodeCode(EMode::Run, (count - 1) * (base.size() + 1) + offset);
    body.push_back(run.front());
    return body;
}

void DecodeRun(std::string_view base, std::string_view body, NDetail::TOutput& out)
{
    NDetail::Require(body.size() >= 2);
    const auto code = NDetail::DecodeCode(EMode::Run, body.substr(0, body.size() - 1));
    const auto offset = code % (base.size() + 1);
    const auto count = code / (base.size() + 1) + 1;
    NDetail::Require(count <= MaxValueSize - base.size());
    out.ValidateSpace(base.size() + count);
    out.Reserve(base.size() + count);
    out.Append(base.substr(0, offset));
    std::memset(out.Extend(count), body.back(), count);
    out.Append(base.substr(offset));
}

std::string EncodeBody(std::string_view base, std::string_view value, const TEncoderOptions& options)
{
    std::string body;
    size_t limit = value.size() + 1;
    auto consider = [&] (std::string candidate) {
        if (!candidate.empty() && candidate.size() < limit) {
            limit = candidate.size();
            body = std::move(candidate);
        }
    };
    const bool fast = options.Mode == EEncoderMode::Fast;
    if (fast && base.size() >= 256) {
        if (base.size() == value.size() && base.size() >= 4_KB) {
            consider(NDetail::EncodeSeries(base, value));
            if (!body.empty() && body.size() <= 4_KB + 1) {
                // A shift can look like a regular series. Look in both directions
                // within the number of literal bytes the series would cost.
                constexpr size_t MinMatch = 16;
                if (body.size() > MinMatch) {
                    const auto offset = NDetail::CommonPrefix(base, value);
                    const auto before = base.substr(offset, body.size());
                    const auto after = value.substr(offset, body.size());
                    if (before.find(after.substr(0, MinMatch)) != std::string_view::npos ||
                        after.find(before.substr(0, MinMatch)) != std::string_view::npos)
                    {
                        consider(NDetail::EncodeQuick(base, value, options.MaxMatchProbes));
                    }
                }
                return body;
            }
        }
        consider(NDetail::EncodeArrays(base, value, options.MaxMatchProbes));
        if (!body.empty() && body.size() <= 1_KB + 1) {
            return body;
        }
    }
    if (base.size() == value.size()) {
        consider(NDetail::EncodeColumn(base, value));
        if (limit <= 4 && !body.empty()) {
            return body;
        }
    }

    if (value.size() >= base.size() + 8) {
        auto run = EncodeRun(base, value);
        if (!run.empty()) {
            consider(std::move(run));
            return body;
        }
    }

    const auto change = std::max(base.size(), value.size()) - std::min(base.size(), value.size());
    // Substantial shifts across packed columns often share an edit layout.
    if (!fast || (change >= 64 && change > base.size() / 48 && NDetail::HasColumns(base, options.Descriptor))) {
        auto fields = NDetail::EncodeFields(base, value, limit, options);
        consider(std::move(fields.Data));
        if (!fast && fields.FixedArrays >= 4 && limit <= 4 + 6 * fields.FixedArrays) {
            return body;
        }
    }

    if (!base.empty() && limit > 1) {
        if (fast) {
            consider(NDetail::EncodeQuick(base, value, options.MaxMatchProbes, /*allowDense*/ true));
        } else {
            consider(NDetail::EncodeBytes(base, value, limit, options));
        }
    }
    return body;
}

void Resize(std::string* data, size_t size)
{
    ResizeUninitialized(*data, size);
}

void Resize(TBuffer* data, size_t size)
{
    data->Resize(size);
}

void DoComputePatch(
    std::string_view base,
    std::string_view value,
    auto* patch,
    const TEncoderOptions& options)
{
    ValidateValueSize(std::max(base.size(), value.size()));
    THROW_ERROR_EXCEPTION_IF(options.MaxMatchProbes < 1 || options.MaxMatchProbes > 256,
        "Invalid FleaDelta match search depth %v, expected 1 to 256",
        options.MaxMatchProbes);
    THROW_ERROR_EXCEPTION_IF(options.Mode != EEncoderMode::Fast && options.Mode != EEncoderMode::Compact,
        "Unknown FleaDelta encoder mode");
    if (base == value) {
        Resize(patch, 0);
        return;
    }

    auto body = value.empty() ? std::string{} : EncodeBody(base, value, options);
    const auto size = body.empty() ? value.size() + 1 : body.size();
    Resize(patch, 1 + size + ChecksumSize);
    auto* data = patch->data();
    data[0] = PatchVersion;
    if (body.empty()) {
        data[1] = static_cast<char>(EMode::Literal);
        if (!value.empty()) {
            std::memcpy(data + 2, value.data(), value.size());
        }
    } else {
        std::memcpy(data + 1, body.data(), size);
    }
    WriteUnaligned<ui64>(data + 1 + size, HostToLittle(NDetail::ComputeChecksum(base, {data, 1 + size})));
}

// Bit readers use the verified checksum as read-ahead padding.
std::string_view ValidateFrame(std::string_view base, std::string_view frame, size_t limit)
{
    THROW_ERROR_EXCEPTION_IF(frame.size() < FrameOverhead || frame.size() > MaxValueSize + FrameOverhead,
        "Invalid FleaDelta frame length %v",
        frame.size());
    THROW_ERROR_EXCEPTION_IF(frame.front() != PatchVersion, "Unsupported FleaDelta version %v", static_cast<ui8>(frame.front()));
    THROW_ERROR_EXCEPTION_IF(frame.size() - FrameOverhead > limit, "FleaDelta result exceeds the size limit");
    const auto content = frame.substr(0, frame.size() - ChecksumSize);
    const auto checksum = LittleToHost(ReadUnaligned<ui64>(frame.data() + content.size()));
    THROW_ERROR_EXCEPTION_IF(NDetail::ComputeChecksum(base, content) != checksum, "FleaDelta checksum mismatch");
    return content.substr(1);
}

void DecodeBody(std::string_view base, std::string_view patch, std::string_view body, NDetail::TOutput& out)
{
    switch (FrameMode(body.front())) {
        case EMode::Structured:
            NDetail::Require(body.size() >= 3);
            if (static_cast<ui8>(body[1]) == NDetail::DenseMarker) {
                DecodeDense(base, patch.substr(3), out);
            } else if (static_cast<ui8>(body[1]) == NDetail::SeriesMarker) {
                DecodeSeries(base, patch.substr(3), out);
            } else {
                out.Reserve(std::min<size_t>(base.size() + std::min<size_t>(2 * body.size(), 16_KB), 256_KB));
                DecodeArrays(base, patch.substr(2), out);
            }
            break;
        case EMode::Run:
            DecodeRun(base, body, out);
            break;
        case EMode::Quick:
            out.Reserve(std::min<size_t>(base.size() + body.size(), 1_MB), NDetail::TOutput::Padding);
            DecodeQuick(base, patch.substr(1), out);
            break;
        case EMode::Word:
        case EMode::Bytes:
            DecodeBytes(base, body, out);
            break;
        case EMode::Fields:
            out.Reserve(std::min<size_t>(base.size(), 256_KB));
            DecodeFields(base, body, out);
            break;
        case EMode::Row:
        case EMode::Broadcast:
            DecodeColumn(base, body, out);
            break;
        default:
            NDetail::InvalidPatch();
    }
    NDetail::Require(out.Size() + FrameOverhead >= patch.size());
}

template <class TResult>
void DoApplyPatch(
    std::string_view base,
    std::optional<std::string_view> patch,
    TResult* result,
    size_t maxDecodedSize)
{
    ValidateValueSize(base.size());
    const size_t limit = std::min(MaxValueSize, maxDecodedSize);
    const auto body = patch ? ValidateFrame(base, *patch, limit) : std::string_view{};
    if (!patch || FrameMode(body.front()) == EMode::Literal) {
        const auto value = patch ? body.substr(1) : base;
        THROW_ERROR_EXCEPTION_IF(value.size() > limit, "FleaDelta result exceeds the size limit");
        Resize(result, value.size());
        if (!value.empty()) {
            std::memcpy(result->data(), value.data(), value.size());
        }
        return;
    }

    if constexpr (std::is_same_v<TResult, TBuffer>) {
        // A later command can still fail, so commit the bytes only on success.
        TBuffer temporary;
        NDetail::TOutput out(limit, &temporary);
        DecodeBody(base, *patch, body, out);
        temporary.Resize(out.Size());
        result->Swap(temporary);
    } else {
        NDetail::TOutput out(limit);
        DecodeBody(base, *patch, body, out);
        *result = std::move(out).Take();
    }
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
    DoComputePatch(base, value, patch, options);
}

std::string ApplyPatch(
    std::string_view base,
    std::optional<std::string_view> patch,
    size_t maxDecodedSize)
{
    std::string result;
    DoApplyPatch(base, patch, &result, maxDecodedSize);
    return result;
}

void ApplyPatchToBuffer(
    std::string_view base,
    std::optional<std::string_view> patch,
    TBuffer* result,
    size_t maxDecodedSize)
{
    DoApplyPatch(base, patch, result, maxDecodedSize);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta
