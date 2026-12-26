#include <yt/yt/flow/library/cpp/flea_delta/codec.h>

#include <yt/yt/flow/library/cpp/flea_delta/private.h>

#include <library/cpp/yt/assert/assert.h>

#include <library/cpp/yt/error/error.h>

#include <util/generic/buffer.h>
#include <util/generic/size_literals.h>

#include <util/system/byteorder.h>

namespace NYT::NFleaDelta {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr size_t MaxFuzzSize = 16_KB;

void ExpectInvalid(std::string_view base, std::string_view patch, size_t limit)
{
    try {
        ApplyPatch(base, patch, limit);
        YT_ABORT();
    } catch (const TErrorException&) {
    }
}

// Check that the two output APIs agree independently of the encoder's choices.
void CheckDecoder(std::string_view base, std::string_view body)
{
    std::string frame(1, '\x01');
    frame.append(body);
    const auto checksum = HostToLittle(NDetail::ComputeChecksum(base, frame));
    frame.append(reinterpret_cast<const char*>(&checksum), sizeof(checksum));

    std::optional<std::string> value;
    try {
        value = ApplyPatch(base, frame, MaxFuzzSize);
    } catch (const TErrorException&) {
    }

    TBuffer result("old", 3);
    try {
        ApplyPatchToBuffer(base, frame, &result, MaxFuzzSize);
        YT_VERIFY(value && result.Size() == value->size());
        YT_VERIFY(result.Empty() || std::string_view(result.Data(), result.Size()) == *value);
    } catch (const TErrorException&) {
        YT_VERIFY(!value);
        YT_VERIFY(std::string_view(result.Data(), result.Size()) == "old");
    }
}

void FuzzOneInput(std::string_view input)
{
    if (input.size() < 2 || input.size() > MaxFuzzSize) {
        return;
    }

    auto control = static_cast<ui8>(input[0]);
    auto split = static_cast<ui8>(input[1]);
    input.remove_prefix(2);
    // Give equal-size series a reachable split even on large inputs.
    auto base = input.substr(0, split == 128 ? input.size() / 2 : split * input.size() / 255);
    auto value = input.substr(base.size());

    CheckDecoder(base, value);

    for (auto mode : {EEncoderMode::Fast, EEncoderMode::Compact}) {
        TEncoderOptions options{.MaxMatchProbes = 1 + control, .Mode = mode};
        auto patch = ComputePatch(base, value, options);
        YT_VERIFY(patch.has_value() == (base != value));
        YT_VERIFY(ApplyPatch(base, patch, value.size()) == value);

        TBuffer output;
        ApplyPatchToBuffer(base, patch, &output, value.size());
        YT_VERIFY(output.Size() == value.size());
        YT_VERIFY(output.Empty() || std::string_view(output.Data(), output.Size()) == value);

        if (!patch) {
            continue;
        }

        YT_VERIFY(!patch->empty() && patch->size() <= value.size() + 10);
        if (!value.empty()) {
            ExpectInvalid(base, *patch, value.size() - 1);
        }

        size_t index = (size_t{control} << 8) | split;
        if (!base.empty()) {
            auto wrongBase = std::string(base);
            wrongBase[index % base.size()] ^= 1;
            ExpectInvalid(wrongBase, *patch, MaxFuzzSize);
        }

        if (NDetail::FrameMode((*patch)[1]) == NDetail::EMode::Structured) {
            // Recompute the checksum to exercise command validation after a mutation.
            auto body = patch->substr(1, patch->size() - 1 - sizeof(ui64));
            body[1 + index % (body.size() - 1)] ^= 1 << (control % 8);
            CheckDecoder(base, body);
        }

        (*patch)[index % patch->size()] ^= 1 << (control % 8);
        ExpectInvalid(base, *patch, MaxFuzzSize);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta

extern "C" int LLVMFuzzerTestOneInput(const ui8* data, size_t size)
{
    NYT::NFleaDelta::FuzzOneInput(std::string_view(reinterpret_cast<const char*>(data), size));
    return 0;
}
