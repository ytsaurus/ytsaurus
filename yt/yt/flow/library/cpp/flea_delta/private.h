#pragma once

#include "codec.h"

#include <library/cpp/yt/error/error.h>

#include <util/system/compiler.h>
#include <util/system/types.h>

#include <bit>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

enum class EMode : ui8
{
    Literal = 0x00,
    Structured = 0x01,
    Run = 0x02,
    Quick = 0x04,
    Word = 0x08,
    Broadcast = 0x10,
    Bytes = 0x20,
    Row = 0x40,
    Fields = 0x80,
};

[[noreturn]] Y_NO_INLINE inline void InvalidPatch()
{
    THROW_ERROR_EXCEPTION("Invalid FleaDelta patch");
}

Y_FORCE_INLINE void Require(bool valid)
{
    if (Y_UNLIKELY(!valid)) {
        InvalidPatch();
    }
}

// The highest set bit is the mode. Lower bits are part of the payload.
inline EMode FrameMode(ui8 marker)
{
    return static_cast<EMode>(std::bit_floor(marker));
}

inline std::string EncodeCode(EMode mode, ui64 value)
{
    const auto first = static_cast<ui8>(mode);
    std::string frame(1, static_cast<char>(first | (value & (first - 1))));
    for (value >>= std::countr_zero(first); value; value >>= 8) {
        frame.push_back(static_cast<char>(value));
    }
    return frame;
}

inline ui64 DecodeCode(EMode mode, std::string_view frame)
{
    Require(frame.size() <= 8 && frame.back() != 0);
    const auto first = static_cast<ui8>(mode);
    ui64 value = static_cast<ui8>(frame.front()) & (first - 1);
    for (size_t i = 1; i < frame.size(); ++i) {
        value |= static_cast<ui64>(static_cast<ui8>(frame[i])) << (8 * (i - 1) + std::countr_zero(first));
    }
    return value;
}

class TOutput;
class TRangeWriter;
class TRangeReader;

// Bind the checksum to the FleaDelta frame layout, even before the first release.
inline constexpr ui64 FrameSeed = 0x466c656144656c74ULL;

ui64 ComputeChecksum(std::string_view base, std::string_view frame);

// The second byte distinguishes dense edits, series and array commands.
inline constexpr ui8 DenseMarker = 0xfe;
inline constexpr ui8 SeriesMarker = 0xff;

std::string EncodeDense(std::string_view base, std::string_view value);
void DecodeDense(std::string_view base, std::string_view padded, TOutput& out);

std::string EncodeSeries(std::string_view base, std::string_view value);
void DecodeSeries(std::string_view base, std::string_view padded, TOutput& out);
std::string EncodeArrays(std::string_view base, std::string_view value, ui32 probes);
void DecodeArrays(std::string_view base, std::string_view padded, TOutput& out);

bool HasColumns(std::string_view wire, const google::protobuf::Descriptor* descriptor);
std::string EncodeQuick(std::string_view base, std::string_view value, ui32 maxProbes, bool allowDense = false);
void DecodeQuick(std::string_view base, std::string_view patch, TOutput& out);

std::string EncodeBytes(std::string_view base, std::string_view value, size_t limit, const TEncoderOptions& options = {});
void DecodeBytes(std::string_view base, std::string_view frame, TOutput& out);

bool EncodeEmbedded(std::string_view base, std::string_view value, size_t limit, TRangeWriter& stream, ui32 maxProbes);
void DecodeEmbedded(std::string_view base, TRangeReader& stream, TOutput& out);

std::string EncodeColumn(std::string_view base, std::string_view value);
void DecodeColumn(std::string_view base, std::string_view frame, TOutput& out);

struct TFieldPatch
{
    std::string Data;
    ui32 FixedArrays = 0;
};

TFieldPatch EncodeFields(
    std::string_view base,
    std::string_view value,
    size_t limit,
    const TEncoderOptions& options);
void DecodeFields(std::string_view base, std::string_view frame, TOutput& out);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
