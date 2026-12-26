#pragma once

#include <util/generic/fwd.h>
#include <util/generic/size_literals.h>

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>

namespace google::protobuf {

class Descriptor;

} // namespace google::protobuf

namespace NYT::NFleaDelta {

////////////////////////////////////////////////////////////////////////////////

enum class EEncoderMode
{
    Fast,
    Compact,
};

struct TEncoderOptions
{
    // Maximum hash chain depth (1 to 256). The predicted position is checked separately.
    int MaxMatchProbes = 32;

    EEncoderMode Mode = EEncoderMode::Fast;

    // Optional schema of the serialized value, borrowed only during encoding.
    const google::protobuf::Descriptor* Descriptor = nullptr;
};

constexpr size_t MaxValueSize = 64_MB;

//! Returns no patch if and only if |base| and |value| are equal.
std::optional<std::string> ComputePatch(
    std::string_view base,
    std::string_view value,
    const TEncoderOptions& options = {});

//! Replaces |patch| with the encoded bytes, or clears it if the inputs are equal.
//! The output buffer must not overlap either input.
void ComputePatchToBuffer(
    std::string_view base,
    std::string_view value,
    TBuffer* patch,
    const TEncoderOptions& options = {});

//! An absent patch returns the base.
//! Throws on an invalid frame, a checksum mismatch or an oversized result.
std::string ApplyPatch(
    std::string_view base,
    std::optional<std::string_view> patch,
    size_t maxDecodedSize = MaxValueSize);

//! Like #ApplyPatch(), replacing |result| after validation.
//! The output buffer must not overlap either input.
void ApplyPatchToBuffer(
    std::string_view base,
    std::optional<std::string_view> patch,
    TBuffer* result,
    size_t maxDecodedSize = MaxValueSize);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta
