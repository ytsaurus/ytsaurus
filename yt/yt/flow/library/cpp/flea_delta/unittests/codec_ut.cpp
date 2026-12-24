#include <yt/yt/flow/library/cpp/flea_delta/codec.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <library/cpp/testing/gtest_extensions/assertions.h>

#include <library/cpp/yt/error/error.h>

#include <library/cpp/yt/farmhash/farm_hash.h>

#include <util/generic/buffer.h>
#include <util/generic/size_literals.h>

#include <util/random/fast.h>

#include <util/system/byteorder.h>

#include <iterator>
#include <limits>

namespace NYT::NFleaDelta {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

// Make a checksummed frame even for invalid instructions.
std::string MakeFrame(std::string_view base, std::string_view payload, char header = '\x01')
{
    std::string frame(1, header);
    frame.append(payload);
    auto checksum = HostToLittle(FarmFingerprint(
        FarmFingerprint(base.data(), base.size()),
        FarmFingerprint(frame.data(), frame.size())));
    frame.append(reinterpret_cast<const char*>(&checksum), sizeof(checksum));
    return frame;
}

void CheckRoundTrip(std::string_view base, std::string_view value, const TEncoderOptions& options = {})
{
    auto patch = ComputePatch(base, value, options);
    EXPECT_EQ(patch.has_value(), base != value);

    TBuffer encoded("old patch", 9);
    ComputePatchToBuffer(base, value, &encoded, options);
    if (patch) {
        ASSERT_FALSE(patch->empty());
        EXPECT_EQ(std::string_view(encoded.Data(), encoded.Size()), *patch);
        EXPECT_LE(patch->size(), value.size() + 11);
        EXPECT_EQ(patch->front(), '\x01');
    } else {
        EXPECT_TRUE(encoded.Empty());
    }

    EXPECT_EQ(ApplyPatch(base, patch, value.size()), value);

    TBuffer decoded("old value", 9);
    ApplyPatchToBuffer(base, patch, &decoded, value.size());
    EXPECT_EQ(std::string_view(decoded.Data(), decoded.Size()), value);

    if (!value.empty()) {
        EXPECT_THROW(ApplyPatch(base, patch, value.size() - 1), TErrorException);
    }
}

TEST(TFleaDeltaTest, EmptyValues)
{
    CheckRoundTrip({}, {});
    CheckRoundTrip({}, "value");
    CheckRoundTrip("value", {});
    CheckRoundTrip("value", "value");
    EXPECT_EQ(ApplyPatch("abc", std::nullopt), "abc");
    EXPECT_THROW(ApplyPatch("abc", std::string_view{}, 3), TErrorException);
}

TEST(TFleaDeltaTest, ReuseBuffers)
{
    TBuffer patch;
    TBuffer result;
    ComputePatchToBuffer("abc", "aXc", &patch);
    auto frame = std::string_view(patch.Data(), patch.Size());
    EXPECT_EQ(ApplyPatch("abc", frame), "aXc");
    ApplyPatchToBuffer("abc", frame, &result);
    EXPECT_EQ(std::string_view(result.Data(), result.Size()), "aXc");

    EXPECT_THROW(ApplyPatchToBuffer("bad", frame, &result), TErrorException);
    EXPECT_THROW(ApplyPatchToBuffer("abc", frame, &result, 2), TErrorException);
    EXPECT_THROW(ApplyPatchToBuffer("abc", std::string_view{}, &result), TErrorException);
    EXPECT_EQ(std::string_view(result.Data(), result.Size()), "aXc");

    ComputePatchToBuffer("abc", "abc", &patch);
    EXPECT_TRUE(patch.Empty());
    ApplyPatchToBuffer("abc", std::nullopt, &result);
    EXPECT_EQ(std::string_view(result.Data(), result.Size()), "abc");
}

TEST(TFleaDeltaTest, VersionOneFrames)
{
    // These frames are independent of future encoder heuristics.
    EXPECT_EQ(ApplyPatch("abc", "\x01\x02\x58\x3a\xb9\xc9\xfd\x7a\x2b\x5b\x47", 3), "aXc");
    EXPECT_EQ(ApplyPatch("abc", std::string_view("\x01\x01\x00\x4d\x59\x61\x13\x10\xe3\xbd\x6b", 11), 0), "");
    EXPECT_EQ(ApplyPatch({}, "\x01\x01\xd2\x01\x78\x79\xbf\x82\x66\x2e\x8e\xd4\x0e\x25", 8), "xyxyxyxy");
    EXPECT_EQ(
        ApplyPatch("0123456789ABCDEFGHIJ", "\x01\x01\x86\x14\x86\x27\xe6\x78\xe5\xa2\x67\x99\x34\xf3", 20),
        "ABCDEFGHIJ0123456789");
}

TEST(TFleaDeltaTest, RejectsUnknownVersions)
{
    for (char version : {'\x02', '\x81'}) {
        auto patch = MakeFrame("abc", "\x02X", version);
        EXPECT_THROW_MESSAGE_HAS_SUBSTR(ApplyPatch("abc", patch, 3), TErrorException, "Unsupported FleaDelta version");
    }
}

TEST(TFleaDeltaTest, EncoderOptions)
{
    constexpr std::string_view Base = "abcdef012345abcdefx";
    constexpr std::string_view Value = "00abcdef012345";
    // The later occurrence matches only "abcdef". A deeper search finds the entire suffix.
    auto shallow = ComputePatch(Base, Value, {.MaxMatchProbes = 1});
    auto deep = ComputePatch(Base, Value, {.MaxMatchProbes = 256});
    EXPECT_EQ(ApplyPatch(Base, shallow, Value.size()), Value);
    EXPECT_EQ(ApplyPatch(Base, deep, Value.size()), Value);
    EXPECT_LT(deep.value().size(), shallow.value().size());

    for (int probes : {-1, 0, 257}) {
        EXPECT_THROW(ComputePatch(Base, Value, {.MaxMatchProbes = probes}), TErrorException);
    }
}

TEST(TFleaDeltaTest, Corruption)
{
    constexpr std::string_view Base = "0123456789abcdefghij";
    auto patch = ComputePatch(Base, "X123456789xyzxyzxyzxyzxyzabcdefghij").value();
    for (ssize_t length = 0; length < std::ssize(patch); ++length) {
        EXPECT_THROW(ApplyPatch(Base, std::string_view(patch).substr(0, length), 100), TErrorException);
    }

    for (auto& byte : patch) {
        for (int bit = 0; bit < 8; ++bit) {
            byte ^= 1 << bit;
            EXPECT_THROW(ApplyPatch(Base, patch, 100), TErrorException);
            byte ^= 1 << bit;
        }
    }

    EXPECT_THROW(ApplyPatch(Base, patch + 'x', 100), TErrorException);
}

TEST(TFleaDeltaTest, WrongBase)
{
    auto patch = ComputePatch("abc", "aXc");
    // The second byte is replaced, but it is still part of the base identity.
    for (auto base : {"", "a", "axc", "xbc", "abcx"}) {
        EXPECT_THROW_MESSAGE_HAS_SUBSTR(ApplyPatch(base, patch, 100), TErrorException, "checksum mismatch");
    }

    EXPECT_THROW(ApplyPatch("wrong", ComputePatch("abc", ""), 0), TErrorException);
}

TEST(TFleaDeltaTest, Instructions)
{
    auto apply = [] (std::string_view base, std::string_view payload) {
        return ApplyPatch(base, MakeFrame(base, payload), 100);
    };

    EXPECT_EQ(apply("abc", std::string_view("\x07\0Z", 3)), "abcZ");
    EXPECT_EQ(apply("abcdef", "\x01\x50XY"), "XYcdef");
    EXPECT_EQ(apply("abcdefgh", "\x01\x80\x08\x80\x0f"), "efghabcd");
    constexpr std::string_view ExtendedLengths(
        "\x01\xff\0\0\x06"
        "abcdefg",
        12);
    EXPECT_EQ(apply({}, ExtendedLengths), "abcdefgabcdefgabcd");
    EXPECT_EQ(apply("ab", std::string_view("\x03\xc8\0z", 4)), "azzzzz");
}

TEST(TFleaDeltaTest, OutputLimit)
{
    // One literal followed by an overlapping copy of length 11 + 2^26.
    auto oversized = MakeFrame({}, std::string_view("\x01\xcf\x80\x80\x80\x20\0z", 8));
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ApplyPatch({}, oversized, std::numeric_limits<size_t>::max()),
        TErrorException,
        "size limit");

    auto repeated = MakeFrame({}, std::string_view("\x01\xcf\x01\0z", 5));
    EXPECT_EQ(ApplyPatch({}, repeated, 13), std::string(13, 'z'));
    EXPECT_THROW(ApplyPatch({}, repeated, 12), TErrorException);
    EXPECT_THROW(ApplyPatch("ab", std::nullopt, 1), TErrorException);
    EXPECT_THROW(ApplyPatch("abc", ComputePatch("abc", "aXc"), 2), TErrorException);
}

TEST(TFleaDeltaTest, ValidateEntirePatch)
{
    // One literal and an overlapping copy reaching exactly 64 MiB.
    constexpr std::string_view FullOutput("\x01\xcf\xf4\xff\xff\x1f\0z", 8);
    auto full = MakeFrame({}, FullOutput);
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(ApplyPatch({}, full, MaxValueSize - 1), TErrorException, "size limit");

    auto badTail = MakeFrame({}, std::string(FullOutput) + '\x01');
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(ApplyPatch({}, badTail, MaxValueSize), TErrorException, "Invalid FleaDelta tail");

    // A replacement and a tail deletion would encode one byte in four bytes.
    auto redundant = MakeFrame("abc", std::string_view("\0X\x01\0", 4));
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(ApplyPatch("abc", redundant, 100), TErrorException, "literal bound");
}

TEST(TFleaDeltaTest, ReorderedBlocks)
{
    auto first = "0123" + std::string(512, 'a');
    auto second = "4567" + std::string(512, 'b');
    auto base = first + second;
    auto value = second + first + second;
    CheckRoundTrip(base, value);
    EXPECT_LT(ComputePatch(base, value).value().size(), 29u);
    CheckRoundTrip(base, second + "abcabcabcabcabc" + first);
    CheckRoundTrip("x" + base, "yz" + second + first);
    CheckRoundTrip(std::string(4_MB, 'a'), "xyz" + first);
}

TEST(TFleaDeltaTest, BinaryEdits)
{
    for (int position : {0, 1, 63, 64, 127, 128, 8191, 8192}) {
        std::string base(position + 32, '\0');
        auto value = base;
        value[position] = '\xff';
        CheckRoundTrip(base, value);
        value.insert(position, 3, 'a');
        CheckRoundTrip(base, value);
        value.erase(position, 7);
        CheckRoundTrip(base, value);
    }
}

TEST(TFleaDeltaTest, RepeatedByte)
{
    for (int length : {6, 11, 12, 139, 140, 255, 256, 257, 512, 4097}) {
        auto run = std::string(length, '\xff');
        CheckRoundTrip("ab", "a" + run + "b");
        CheckRoundTrip("acb", "a" + run + "b");
        CheckRoundTrip({}, run);
    }
}

TEST(TFleaDeltaTest, TruncatedInstructions)
{
    // One replacement keeps these truncated commands above the minimum frame length.
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ApplyPatch("abc", MakeFrame("abc", std::string_view("\0X\0", 3)), 3),
        TErrorException,
        "Invalid FleaDelta replacement");
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ApplyPatch("abc", MakeFrame("abc", std::string_view("\0X\x01", 3)), 3),
        TErrorException,
        "Missing FleaDelta block");
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ApplyPatch("abc", MakeFrame("abc", std::string_view("\0X\x80", 3)), 3),
        TErrorException,
        "Malformed FleaDelta varint");
}

TEST(TFleaDeltaTest, InvalidVarint)
{
    constexpr std::string_view Base = "0123456789";
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ApplyPatch(Base, MakeFrame(Base, std::string(9, '\x80') + "\x02X"), Base.size()),
        TErrorException,
        "Malformed FleaDelta varint");
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ApplyPatch(Base, MakeFrame(Base, std::string_view("\x80\0X", 3)), Base.size()),
        TErrorException,
        "Malformed FleaDelta varint");
}

TEST(TFleaDeltaTest, EmptyTail)
{
    EXPECT_EQ(ApplyPatch("abc", MakeFrame("abc", std::string_view("\x05\0", 2)), 3), "ab");
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ApplyPatch("abc", MakeFrame("abc", std::string_view("\x07\0", 2)), 3),
        TErrorException,
        "Invalid FleaDelta tail");
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ApplyPatch("abcdef", MakeFrame("abcdef", std::string_view("\x01\x50XY\0", 5)), 6),
        TErrorException,
        "Invalid FleaDelta tail");
}

TEST(TFleaDeltaTest, InvalidPatch)
{
    for (const auto& patch : {
            std::string("\x06Z"),
            std::string("\x01\x01"),
            std::string("\x01\x40"),
            std::string("\x01\x80"),
            std::string("\x01\x80\x01"),
            std::string("\x01\x80\x08"),
            std::string("\x01\xc0\0", 3),
            std::string("\x01\xc8\x01x"),
            std::string("\x01\xd0\0x", 4),
            std::string("\x01\xc7"),
            std::string("\x01\xf8"),
            std::string("\x01\x47") + std::string(9, '\xff') + "\x01",
            std::string("\x01\x78") + std::string(9, '\xff') + "\x01",
            std::string("\x01\x80") + std::string(9, '\xff') + "\x01",
            std::string(11, '\xff'),
         }) {
        EXPECT_THROW(ApplyPatch("abc", MakeFrame("abc", patch), 100), TErrorException);
    }
}

TEST(TFleaDeltaTest, RandomEdits)
{
    TReallyFastRng32 random(731);
    for (int trial = 0; trial < 1024; ++trial) {
        std::string base(random.Uniform(4_KB), '\0');
        for (auto& byte : base) {
            byte = static_cast<char>(random.Uniform(256));
        }

        auto value = base;
        for (int edit = 0; edit < trial % 16; ++edit) {
            value.replace(
                random.Uniform(value.size() + 1),
                random.Uniform(32),
                random.Uniform(32),
                static_cast<char>(random.Uniform(256)));
        }

        CheckRoundTrip(base, value, {.MaxMatchProbes = 1 + trial % 256});
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta
