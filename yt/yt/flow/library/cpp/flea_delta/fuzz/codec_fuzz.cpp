#include <yt/yt/flow/library/cpp/flea_delta/codec.h>

#include <library/cpp/yt/assert/assert.h>

#include <library/cpp/yt/error/error.h>

#include <library/cpp/yt/farmhash/farm_hash.h>

#include <util/generic/size_literals.h>

#include <util/system/byteorder.h>

namespace NYT::NFleaDelta {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr size_t MaxFuzzSize = 4_KB;

void ExpectInvalid(std::string_view base, std::string_view patch, size_t limit)
{
    try {
        ApplyPatch(base, patch, limit);
        YT_ABORT();
    } catch (const TErrorException&) {
    }
}

void CheckDecoder(std::string_view base, std::string_view patch)
{
    std::string value;
    try {
        value = ApplyPatch(base, patch, MaxFuzzSize);
    } catch (const TErrorException&) {
        return;
    }

    YT_VERIFY(value.size() <= MaxFuzzSize);

    if (!value.empty()) {
        ExpectInvalid(base, patch, value.size() - 1);
    }

    YT_VERIFY(ApplyPatch(base, patch, value.size()) == value);
    YT_VERIFY(ApplyPatch(base, ComputePatch(base, value), value.size()) == value);
}

void FuzzOneInput(std::string_view input)
{
    if (input.size() < 2 || input.size() > MaxFuzzSize) {
        return;
    }

    auto control = static_cast<ui8>(input[0]);
    auto split = static_cast<ui8>(input[1]);
    input.remove_prefix(2);
    auto base = input.substr(0, split * input.size() / 255);
    auto value = input.substr(base.size());

    TEncoderOptions options{.MaxMatchProbes = 1 + control};
    auto patch = ComputePatch(base, value, options);

    YT_VERIFY(patch.has_value() == (base != value));
    YT_VERIFY(ApplyPatch(base, patch, value.size()) == value);

    if (patch) {
        YT_VERIFY(!patch->empty());

        size_t index = (size_t{control} << 8) | split;
        if (!base.empty()) {
            auto wrongBase = std::string(base);
            wrongBase[index % base.size()] ^= 1;
            ExpectInvalid(wrongBase, *patch, MaxFuzzSize);
        }

        (*patch)[index % patch->size()] ^= 1 << (control % 8);
        ExpectInvalid(base, *patch, MaxFuzzSize);
    }

    CheckDecoder(base, value);

    // Exercise the instruction parser independently of the checksum.
    std::string frame(1, '\x01');
    frame.append(value);
    auto checksum = HostToLittle(FarmFingerprint(
        FarmFingerprint(base.data(), base.size()),
        FarmFingerprint(frame.data(), frame.size())));
    frame.append(reinterpret_cast<const char*>(&checksum), sizeof(checksum));
    CheckDecoder(base, frame);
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
