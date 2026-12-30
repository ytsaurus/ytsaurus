#include <yt/yt/flow/library/cpp/flea_delta/codec.h>
#include <yt/yt/flow/library/cpp/flea_delta/private.h>

#include <yt/yt/flow/library/cpp/flea_delta/unittests/proto/current.pb.h>

#include <contrib/libs/xxhash/xxhash.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <library/cpp/testing/gtest_extensions/assertions.h>

#include <library/cpp/yt/error/error.h>

#include <util/generic/buffer.h>
#include <util/generic/size_literals.h>

#include <util/random/fast.h>

#include <util/system/byteorder.h>

#include <limits>

namespace NYT::NFleaDelta {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

// Supply a valid checksum even when testing malformed payloads.
std::string MakeFrame(std::string_view base, std::string_view payload, char version = '\x01')
{
    std::string frame(1, version);
    frame.append(payload);
    const ui64 seed = XXH3_64bits(base.data(), base.size());
    const ui64 checksum = HostToLittle(XXH3_64bits_withSeed(frame.data(), frame.size(), seed ^ NDetail::FrameSeed));
    frame.append(reinterpret_cast<const char*>(&checksum), sizeof(checksum));
    return frame;
}

void CheckDecodeError(std::string_view base, std::optional<std::string_view> patch, size_t limit = MaxValueSize)
{
    EXPECT_THROW(ApplyPatch(base, patch, limit), TErrorException);

    TBuffer result("previous", 8);
    EXPECT_THROW(ApplyPatchToBuffer(base, patch, &result, limit), TErrorException);
    EXPECT_EQ(std::string_view(result.Data(), result.Size()), "previous");
}

void CheckRoundTrip(std::string_view base, std::string_view value, TEncoderOptions options = {})
{
    for (auto mode : {EEncoderMode::Fast, EEncoderMode::Compact}) {
        SCOPED_TRACE(mode == EEncoderMode::Fast ? "Fast" : "Compact");
        options.Mode = mode;
        auto patch = ComputePatch(base, value, options);
        ASSERT_EQ(patch.has_value(), base != value);

        TBuffer encoded("old patch", 9);
        ComputePatchToBuffer(base, value, &encoded, options);
        if (patch) {
            ASSERT_GE(patch->size(), 10u);
            EXPECT_EQ(std::string_view(encoded.Data(), encoded.Size()), *patch);
            EXPECT_LE(patch->size(), value.size() + 10);
            EXPECT_EQ(patch->front(), '\x01');
            if (mode == EEncoderMode::Compact) {
                EXPECT_NE(NDetail::FrameMode((*patch)[1]), NDetail::EMode::Quick);
            }
        } else {
            EXPECT_TRUE(encoded.Empty());
        }

        EXPECT_EQ(ApplyPatch(base, patch, value.size()), value);
        TBuffer decoded("old value", 9);
        ApplyPatchToBuffer(base, patch, &decoded, value.size());
        EXPECT_EQ(std::string_view(decoded.Data(), decoded.Size()), value);

        if (!value.empty()) {
            CheckDecodeError(base, patch, value.size() - 1);
        }
    }
}

void CheckStructuredPatch(std::string_view base, std::string_view value, bool series)
{
    auto patch = ComputePatch(base, value);
    ASSERT_TRUE(patch);
    ASSERT_GT(patch->size(), 10u);
    ASSERT_EQ(NDetail::FrameMode((*patch)[1]), NDetail::EMode::Structured);
    EXPECT_EQ(static_cast<ui8>((*patch)[2]) == NDetail::SeriesMarker, series);
    CheckRoundTrip(base, value);
    EXPECT_EQ(ApplyPatch(base, patch), value);
    CheckDecodeError(value, patch);

    auto body = patch->substr(1, patch->size() - 1 - sizeof(ui64));
    CheckDecodeError(base, MakeFrame(base, body + "x"));
    body.pop_back();
    CheckDecodeError(base, MakeFrame(base, body));
    patch->back() ^= 1;
    CheckDecodeError(base, patch);
}

TEST(TFleaDeltaTest, SingleRowInPairedColumns)
{
    NTest::TCurrent base;
    for (int i = 0; i < 16; ++i) {
        auto* row = base.add_rows();
        row->set_key(i + 1);
        for (int j = 0; j < (i == 1 ? 1 : 3); ++j) {
            row->add_keys(10 * j);
            row->add_weights(i + j);
            row->add_counts(100 + j);
        }
    }
    auto value = base;
    for (auto& row : *value.mutable_rows()) {
        int index = row.key() % row.keys_size();
        row.set_weights(index, -1.0f);
        row.set_counts(index, 42);
    }
    const auto source = base.SerializeAsString();
    CheckStructuredPatch(source, value.SerializeAsString(), /*series*/ false);

    auto body = NDetail::EncodeArrays(source, value.SerializeAsString(), TEncoderOptions{}.MaxMatchProbes);
    ASSERT_GT(body.size(), 2u);
    // Neither the old array layout nor an out-of-range index is valid.
    ASSERT_EQ(static_cast<ui8>(body[1]), 0x80);
    body[1] = 0;
    CheckDecodeError(source, MakeFrame(source, body));
    body[1] = '\x80';
    ASSERT_EQ(body[2] & 7, 1 << 1);
    body[2] |= 3 << 1;
    CheckDecodeError(source, MakeFrame(source, body));

    value.mutable_rows(2)->set_counts(2, 77);
    value.mutable_rows(3)->set_weights(1, base.rows(3).weights(1));
    value.mutable_rows(4)->set_keys(0, 1);
    CheckStructuredPatch(source, value.SerializeAsString(), /*series*/ false);
}

TEST(TFleaDeltaTest, ParallelArrays)
{
    auto make = [] (bool change) {
        NTest::TCurrent message;
        for (ui32 i = 1; i <= 14; ++i) {
            auto* row = message.add_rows();
            row->set_key(i);
            for (ui32 j = 0; j < 20; ++j) {
                if (i == 10 && j == (change ? 2 : 5)) {
                    continue;
                }
                row->add_keys(200 * j);
                row->add_weights(i == 11 && j == 4 && change ? -0.0f : j);
                row->add_metrics((ui64{i} << 48) + j);
            }
        }
        return message;
    };

    auto base = make(false);
    auto value = make(true);
    CheckStructuredPatch(base.SerializeAsString(), value.SerializeAsString(), /*series*/ false);
    value.mutable_rows()->SwapElements(11, 13);
    value.mutable_rows()->RemoveLast();
    CheckStructuredPatch(base.SerializeAsString(), value.SerializeAsString(), /*series*/ false);
    CheckStructuredPatch(value.SerializeAsString(), base.SerializeAsString(), /*series*/ false);

    // Non-monotone keys and a change of layout must still round-trip.
    value.mutable_rows(9)->set_keys(3, 0);
    value.mutable_rows(10)->clear_weights();
    CheckRoundTrip(base.SerializeAsString(), value.SerializeAsString());
}

TEST(TFleaDeltaTest, InsertedArrayWorkBudget)
{
    auto make = [] (ui32 count) {
        NTest::TRow row;
        row.set_key(count);
        for (ui32 index = 1; index <= count; ++index) {
            row.add_keys(index);
            row.add_weights(index);
            row.add_metrics(index);
        }
        NTest::TCurrent message;
        for (int rowIndex = 0; rowIndex < 128; ++rowIndex) {
            *message.add_rows() = row;
        }
        return message.SerializeAsString();
    };

    const auto base = make(1);
    const auto value = make(512);
    const auto body = NDetail::EncodeArrays(base, value, TEncoderOptions{}.MaxMatchProbes);
    ASSERT_FALSE(body.empty());
    EXPECT_EQ(ApplyPatch(base, MakeFrame(base, body)), value);

    // Reusing a larger template and writing the inserted cells together exceed the budget.
    const auto larger = make(64);
    EXPECT_TRUE(NDetail::EncodeArrays(larger, value, TEncoderOptions{}.MaxMatchProbes).empty());
    CheckDecodeError(larger, MakeFrame(larger, body));
    EXPECT_EQ(ApplyPatch(larger, ComputePatch(larger, value), value.size()), value);
}

TEST(TFleaDeltaTest, ShiftedWordSeries)
{
    auto make = [] (ui32 start) {
        std::string data(4_KB, 'x');
        for (ui32 index = start; index < start + 250; ++index) {
            const ui64 word = HostToLittle(ui64{index} * 0x010101);
            data.append(reinterpret_cast<const char*>(&word), sizeof(word));
        }
        return data;
    };

    auto check = [] (std::string_view base, std::string_view value) {
        const auto patch = ComputePatch(base, value);
        ASSERT_TRUE(patch);
        EXPECT_EQ(ApplyPatch(base, patch), value);
        // Two edits suffice to shift the whole sequence by one record.
        EXPECT_LE(patch->size(), 32u);
    };

    const auto first = make(1);
    const auto second = make(2);
    check(first, second);
    check(second, first);
}

TEST(TFleaDeltaTest, RepeatedAndStridedWordEdits)
{
    for (ui32 step : {0, 4, 31, 128}) {
        std::string base = "x";
        auto value = base;
        for (ui32 i = 0; i < 145; ++i) {
            const ui32 old = i % 7 == 0 ? 0u : (0x3f000000u + (i % 31) * 15773);
            const ui32 delta = i % 19 == 0 ? 0x80000001u : (i % 3 == 0 ? -1857u : 1877u);
            const ui32 from = HostToLittle(old);
            const ui32 to = HostToLittle(old + delta);
            for (ui32 k = 0; k < (i == 0 ? 137u : 1u); ++k) {
                base.append(reinterpret_cast<const char*>(&from), sizeof(from));
                value.append(reinterpret_cast<const char*>(&to), sizeof(to));
            }
            base.append(step, 'z');
            value.append(step, 'z');
        }
        base.append(4_KB, 'a');
        value.append(4_KB, 'a');
        CheckStructuredPatch(base, value, /*series*/ true);
    }
}

TEST(TFleaDeltaTest, MalformedStructuredCommands)
{
    using namespace std::literals;
    constexpr auto Base = "abcdefgh"sv;
    // Invalid array header, missing base field, invalid count and a 33-bit word.
    for (auto body : {"\x01\xa4\x00"sv, "\x01\x80\x00"sv, "\x01\xff\x00"sv, "\x01\xff\x01\xfb"sv}) {
        CheckDecodeError(Base, MakeFrame(Base, body));
    }
}

TEST(TFleaDeltaTest, EmptyValues)
{
    CheckRoundTrip({}, {});
    constexpr std::string_view Bytes("\0\xff\0", 3);
    CheckRoundTrip({}, Bytes);
    EXPECT_EQ(ComputePatch({}, Bytes).value().size(), Bytes.size() + 10);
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

TEST(TFleaDeltaTest, RejectsPreviousLayout)
{
    using namespace std::string_view_literals;

    // The old layout decoded this frame as "Xbc", with an implicit suffix.
    CheckDecodeError("abc", "\x01\x00\x58\x03\x11\x4f\x66\x9c\xdf\xc4\x2f"sv, 3);
    EXPECT_EQ(ApplyPatch("abc", ComputePatch("abc", "X"), 3), "X");
}

TEST(TFleaDeltaTest, BufferCapacity)
{
    const std::string base(64_KB, 'a');
    TBuffer result;
    ApplyPatchToBuffer(base, ComputePatch(base, ""), &result);
    EXPECT_EQ(result.Capacity(), 0u);

    auto changed = base;
    ++changed.back();
    ApplyPatchToBuffer(base, ComputePatch(base, changed), &result);
    EXPECT_EQ(result.Capacity(), base.size());
    EXPECT_EQ(std::string_view(result.Data(), result.Size()), changed);

    const auto* data = result.Data();
    ApplyPatchToBuffer(base, std::nullopt, &result);
    EXPECT_EQ(result.Data(), data);
    EXPECT_EQ(std::string_view(result.Data(), result.Size()), base);
    ApplyPatchToBuffer(base, ComputePatch(base, "x"), &result);
    EXPECT_EQ(result.Data(), data);
    EXPECT_EQ(std::string_view(result.Data(), result.Size()), "x");
}

TEST(TFleaDeltaTest, VersionOneFrames)
{
    using namespace std::string_view_literals;

    // Keep decoding independent of the current encoder's choice of commands.
    EXPECT_EQ(ApplyPatch("a", "\x01\x00\x62\xc6\xeb\xab\x17\x7b\x33\xe8\x9a"sv), "b");
    EXPECT_EQ(ApplyPatch(
        "0123456789abcdefghij",
        "\x01\x0f\xa8\x4a\xe8\x96\x7f\x8a\xde\x04\x48\xc9"sv),
        "01234XY789abcdefghij");
    constexpr std::string_view Base = "abcdefghijklmnopqrstuvwxyz";
    constexpr std::string_view Value = "abcdeZghijklmnopqrstuvwx";
    EXPECT_EQ(ApplyPatch(Base, "\x01\x05\x83\x72\x4b\x39\x00\xa8\x8e\x49\x21\xbf\xa6\xbd\x83"sv), Value);
    EXPECT_EQ(ApplyPatch(Base, "\x01\x33\xe3\xef\x82\xb7\x1e\x28\x23\x76\x5c\x38\xe3\x12"sv), Value);
    EXPECT_EQ(ApplyPatch(
        "\x0a\x0a"
        "abcdefghij"
        "\x10\x02",
        "\x01\x90\x20\x80\x66\x9d\x96\x4c\x63\x2c"sv),
        "\x0a\x0a"
        "abcdefghij"
        "\x10\x03");
}

TEST(TFleaDeltaTest, RejectsUnknownVersions)
{
    constexpr std::string_view Literal("\0value", 6);
    EXPECT_EQ(ApplyPatch("abc", MakeFrame("abc", Literal)), "value");
    for (char version : {'\0', '\x02', '\x81', '\x82'}) {
        auto patch = MakeFrame("abc", Literal, version);
        EXPECT_THROW_MESSAGE_HAS_SUBSTR(ApplyPatch("abc", patch), TErrorException, "Unsupported FleaDelta version");
    }
}

TEST(TFleaDeltaTest, EncoderOptions)
{
    // The later indexed occurrence matches only the first word.
    constexpr std::string_view Base = "abcdefghijklmnopqrstuvwxabcd.....";
    constexpr std::string_view Value = "00abcdefghijklmnopqrstuvwx";
    const auto shallow = ComputePatch(Base, Value, {.MaxMatchProbes = 1});
    const auto deep = ComputePatch(Base, Value, {.MaxMatchProbes = 256});
    ASSERT_TRUE(shallow);
    ASSERT_TRUE(deep);
    EXPECT_LT(deep->size(), shallow->size());
    CheckRoundTrip(Base, Value, {.MaxMatchProbes = 1});
    CheckRoundTrip(Base, Value, {.MaxMatchProbes = 256});
    EXPECT_THROW(ComputePatch(Base, Value, {.Mode = static_cast<EEncoderMode>(-1)}), TErrorException);

    for (auto mode : {EEncoderMode::Fast, EEncoderMode::Compact}) {
        for (int probes : {-1, 0, 257}) {
            TEncoderOptions options{.MaxMatchProbes = probes, .Mode = mode};
            EXPECT_THROW(ComputePatch(Base, Value, options), TErrorException);
            TBuffer patch("previous", 8);
            EXPECT_THROW(ComputePatchToBuffer(Base, Value, &patch, options), TErrorException);
            EXPECT_EQ(std::string_view(patch.Data(), patch.Size()), "previous");
        }
    }
}

TEST(TFleaDeltaTest, AdjacentReplacements)
{
    constexpr std::string_view Base = "0123456789abcdefghij";
    constexpr std::string_view Value = "01234XY789abcdefghij";
    CheckRoundTrip(Base, Value);
}

TEST(TFleaDeltaTest, IndexWidth)
{
    for (int length : {65'535, 65'536}) {
        auto base = std::string(length, 'a');
        base.replace(length - 12, 12, "abcdefghijkl");
        auto value = base;
        value.replace(0, 12, base, length - 12, 12);
        value.replace(length - 24, 24, "zyxwvutsrqponmlkjihgfedc");
        CheckRoundTrip(base, value);
        CheckRoundTrip(base, value.substr(3));
        CheckRoundTrip({}, value);
    }
}

TEST(TFleaDeltaTest, DecodeBufferBoundaries)
{
    for (auto limit : {4_KB, 4_KB + 1, 256_KB, 256_KB + 1, 1_MB, 1_MB + 1}) {
        std::string base(limit, 'a');
        auto value = base;
        value.replace(1, 5, "12345");
        CheckRoundTrip(base, value);
        EXPECT_EQ(ApplyPatch(base, ComputePatch(base, value)), value);
    }
}

TEST(TFleaDeltaTest, Corruption)
{
    std::string base(512, 'a');
    auto value = base;
    value.replace(11, 6, "abcdefg");
    value.replace(400, 5, "xyz");

    for (auto mode : {EEncoderMode::Fast, EEncoderMode::Compact}) {
        auto patch = ComputePatch(base, value, {.Mode = mode});
        ASSERT_TRUE(patch);
        EXPECT_EQ(ApplyPatch(base, patch), value);
        auto badChecksum = *patch;
        badChecksum.back() ^= 1;
        EXPECT_THROW_MESSAGE_HAS_SUBSTR(ApplyPatch(base, badChecksum), TErrorException, "checksum mismatch");

        for (size_t length = 0; length < patch->size(); ++length) {
            CheckDecodeError(base, std::string_view(*patch).substr(0, length));
        }

        for (auto& byte : *patch) {
            for (int bit = 0; bit < 8; ++bit) {
                byte ^= 1 << bit;
                CheckDecodeError(base, patch);
                byte ^= 1 << bit;
            }
        }
        CheckDecodeError(base, *patch + 'x');
    }
}

TEST(TFleaDeltaTest, WrongBase)
{
    for (auto mode : {EEncoderMode::Fast, EEncoderMode::Compact}) {
        auto patch = ComputePatch("abc", "aXc", {.Mode = mode});
        // The second byte is replaced, but it is still part of the base identity.
        for (auto base : {"", "a", "axc", "xbc", "abcx"}) {
            EXPECT_THROW_MESSAGE_HAS_SUBSTR(ApplyPatch(base, patch), TErrorException, "checksum mismatch");
        }
        CheckDecodeError("wrong", ComputePatch("abc", "", {.Mode = mode}), 0);
    }
}

TEST(TFleaDeltaTest, OutputLimit)
{
    std::string oversized(MaxValueSize + 1, 'a');
    auto base = std::string_view(oversized).substr(1);
    for (auto mode : {EEncoderMode::Fast, EEncoderMode::Compact}) {
        EXPECT_FALSE(ComputePatch(base, base, {.Mode = mode}));
        EXPECT_THROW(ComputePatch(base, oversized, {.Mode = mode}), TErrorException);
        EXPECT_THROW(ComputePatch(oversized, base, {.Mode = mode}), TErrorException);
    }
    CheckDecodeError(oversized, std::nullopt, std::numeric_limits<size_t>::max());

    // Quick copies the unedited suffix, so the same insertion adds one byte to either base.
    auto insert = NDetail::EncodeQuick("abcdefgh", "Xabcdefgh", TEncoderOptions{}.MaxMatchProbes);
    ASSERT_FALSE(insert.empty());
    EXPECT_EQ(ApplyPatch("abcdefgh", MakeFrame("abcdefgh", insert)), "Xabcdefgh");
    auto patch = MakeFrame(base, insert);
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ApplyPatch(base, patch, std::numeric_limits<size_t>::max()),
        TErrorException,
        "size limit");
    CheckDecodeError(base, patch, std::numeric_limits<size_t>::max());
}

TEST(TFleaDeltaTest, ValidateEntirePatch)
{
    // Broadcast to both fields. The second field is a varint in the malformed projection.
    constexpr std::string_view TwoWords =
        "\x0d"
        "abcd"
        "\x15"
        "efgh";
    constexpr std::string_view OneWord =
        "\x0d"
        "abcd"
        "\x10\x01";
    EXPECT_EQ(ApplyPatch(TwoWords, MakeFrame(TwoWords, "\x13")),
        "\x0d"
        "bbcd"
        "\x15"
        "bbcd");
    CheckDecodeError(OneWord, MakeFrame(OneWord, "\x13"));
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

TEST(TFleaDeltaTest, RepeatedInsertion)
{
    const std::string base(4096, 'a');
    for (auto mode : {EEncoderMode::Fast, EEncoderMode::Compact}) {
        for (auto offset : {0, 2048, 4096}) {
            auto value = base;
            value.insert(offset, 128, '\0');
            auto patch = ComputePatch(base, value, {.Mode = mode});
            ASSERT_TRUE(patch);
            EXPECT_LE(patch->size(), 15u);
            EXPECT_EQ(ApplyPatch(base, patch), value);
            CheckDecodeError(base, patch, value.size() - 1);
        }
        const std::string value(4097, '\xff');
        auto patch = ComputePatch({}, value, {.Mode = mode});
        ASSERT_TRUE(patch);
        EXPECT_LE(patch->size(), 15u);
        EXPECT_EQ(ApplyPatch({}, patch), value);
    }
}

TEST(TFleaDeltaTest, RangeFrameBoundaries)
{
    using namespace std::string_view_literals;
    const auto check = [] (std::string_view base, std::string_view payload, std::string_view expected) {
        const auto frame = MakeFrame(base, payload);
        EXPECT_EQ(ApplyPatch(base, frame), expected);
        TBuffer output;
        ApplyPatchToBuffer(base, frame, &output);
        EXPECT_EQ(std::string_view(output.Data(), output.Size()), expected);
        CheckDecodeError(base, frame, expected.size() - 1);
        CheckDecodeError(base, MakeFrame(base, payload.substr(0, payload.size() - 1)));
        CheckDecodeError(base, MakeFrame(base, std::string(payload) + "x"));
    };
    check("abcdefghijklmnopqrstuvwxyz", "\x33\xe3\xef\x82\xb7"sv, "abcdeZghijklmnopqrstuvwx");
    check(
        "\x0a\x0a"
        "abcdefghij"
        "\x10\x02"sv,
        "\x90"sv,
        "\x0a\x0a"
        "abcdefghij"
        "\x10\x03"sv);
}

TEST(TFleaDeltaTest, InvalidPatch)
{
    constexpr std::string_view Base = "abcd";
    EXPECT_EQ(ApplyPatch(Base, MakeFrame(Base, "\x08")), "bbcd");
    CheckDecodeError(Base, MakeFrame(Base, {}));
    CheckDecodeError("abc", MakeFrame("abc", "\x08"));
    CheckDecodeError(Base, MakeFrame(Base, std::string_view("\x08\0", 2)));
    CheckDecodeError(Base, MakeFrame(Base, "\x0f\xff\xff\xff\xff"));
    CheckDecodeError(Base, MakeFrame(Base, "\x08" + std::string(8, '\xff')));
    CheckDecodeError(Base, MakeFrame(Base, "\x04"));
    CheckDecodeError(Base, MakeFrame(Base, "\x07\x80\x80\x80\x80"));
    for (char marker : {'\x01', '\x02', '\x03'}) {
        CheckDecodeError(Base, MakeFrame(Base, std::string(1, marker)));
    }
}

TEST(TFleaDeltaTest, ShortReplacementsAcrossDenseThreshold)
{
    std::string base;
    for (int i = 0; i < 4096; ++i) {
        base += '\xff';
        base += static_cast<char>(i / 64);
        base += static_cast<char>(i % 64);
    }
    auto value = base;
    for (size_t i = 0; i < value.size(); i += 3) {
        value[i] = '\xfe';
    }

    // Only two bytes match between replacements, too few for a Dense copy.
    auto check = [] (std::string_view before, std::string_view after, size_t prefixSize = 0) {
        const auto patch = ComputePatch(before, after);
        ASSERT_TRUE(patch);
        EXPECT_LT(patch->size(), (after.size() - prefixSize) / 3);
        EXPECT_EQ(ApplyPatch(before, patch), after);
    };
    check(base.substr(0, 12_KB - 1), value.substr(0, 12_KB - 1));
    check(base, value);
    check(base, value + 'x');
    const std::string prefix(128_KB, 'p');
    check(prefix + base, prefix + value, prefix.size());
    value.insert(value.size() / 2, 1, 'x');
    check(base, value);
}

TEST(TFleaDeltaTest, RepeatedWordsBeyondLiteralLimit)
{
    // The replacements exceed 16 KiB, but only 32 distinct words recur.
    std::string base;
    std::string value;
    for (int i = 0; i < 8192; ++i) {
        const auto first = 128 + 3 * (i % 32);
        base.append(3, '\xff');
        value += static_cast<char>(first);
        value += static_cast<char>(first + 1);
        value += static_cast<char>(first + 2);
        base += static_cast<char>(i >> 7);
        base += static_cast<char>(i & 127);
        value.append(base, base.size() - 2, 2);
    }
    value += '\xfd';

    const auto patch = ComputePatch(base, value);
    ASSERT_TRUE(patch);
    EXPECT_LT(patch->size(), value.size() / 3);
    EXPECT_EQ(ApplyPatch(base, patch), value);
}

TEST(TFleaDeltaTest, SparseEditsWithShifts)
{
    TFastRng64 rng(310);
    std::string base(192_KB, 0);
    for (auto& ch : base) {
        ch = static_cast<char>(rng.GenRand());
    }

    std::string value;
    for (size_t i = 0; i < base.size(); i += 192) {
        auto record = base.substr(i, 192);
        record[0] ^= 1;
        record[4] ^= 1;
        record.insert(96, 1, '!');
        value += record;
    }

    auto check = [&] (size_t limit) {
        const auto patch = ComputePatch(base, value);
        ASSERT_TRUE(patch);
        EXPECT_LT(patch->size(), limit);
        EXPECT_EQ(ApplyPatch(base, patch), value);
    };
    // Only three bytes match between the replacements in each record.
    check(6_KB);

    // One long insertion among small edits, followed by an unchanged suffix.
    value.resize(256 * 193);
    value.append(base, 256 * 192);
    value.insert(96, 512, 'x');
    check(2_KB);

    // A long unchanged suffix follows irregular deletions, with one edit at the end.
    value.clear();
    size_t pos = 0;
    for (int i = 0; i < 540; ++i) {
        const auto keep = 12 + rng.GenRand() % 49;
        value.append(base, pos + 24, keep);
        pos += 24 + keep;
    }
    value.append(base, pos);
    value.back() ^= 1;
    check(2_KB);

    // Repeated deletions are cheap to encode even in long edit lists.
    base.resize(72 * 1800);
    value.clear();
    for (size_t i = 0; i < base.size(); i += 72) {
        value.append(base, i + 24, 48);
    }
    check(2_KB);
}

TEST(TFleaDeltaTest, DenseEdits)
{
    TFastRng64 rng(312);
    std::string base(2_MB, 0);
    for (auto& ch : base) {
        ch = static_cast<char>(rng.GenRand());
    }
    auto value = base;
    for (size_t i = 0; i < value.size(); i += 21) {
        value[i] ^= 1;
    }
    value.append(8192, 'x');
    auto patch = ComputePatch(base, value);
    ASSERT_TRUE(patch);
    ASSERT_LT(patch->size(), value.size() / 4);
    ASSERT_EQ(NDetail::FrameMode((*patch)[1]), NDetail::EMode::Structured);
    EXPECT_EQ(static_cast<ui8>((*patch)[2]), NDetail::DenseMarker);
    EXPECT_EQ(ApplyPatch(base, patch, value.size()), value);
    TBuffer result;
    ApplyPatchToBuffer(base, patch, &result, value.size());
    EXPECT_EQ(std::string_view(result.Data(), result.Size()), value);
    CheckDecodeError(base, patch, value.size() - 1);
    CheckDecodeError(value, patch);
    const auto body = patch->substr(1, patch->size() - 1 - sizeof(ui64));
    CheckDecodeError(base, MakeFrame(base, body + "x"));
    CheckDecodeError(base, MakeFrame(base, body.substr(0, body.size() - 1)));
}

TEST(TFleaDeltaTest, DenseLiteralBlocks)
{
    TFastRng64 rng(729);
    std::string value(256_KB + 1, 0);
    for (auto& ch : value) {
        ch = static_cast<char>(rng.GenRand());
    }
    value += value;
    const auto patch = ComputePatch("base", value);
    ASSERT_TRUE(patch);
    EXPECT_LT(patch->size(), 300_KB);
    EXPECT_EQ(ApplyPatch("base", patch), value);
}

TEST(TFleaDeltaTest, InvalidDenseCommands)
{
    constexpr std::string_view Base = "abcdefghijkl";
    // Redirect a valid base copy to a position before the start of the output.
    std::string body("\x01\xfe\x0c\x01\0\0\0\0\0\x08\0\0", 12);
    EXPECT_EQ(ApplyPatch(Base, MakeFrame(Base, body)), Base);
    body.back() = '\x21';
    CheckDecodeError(Base, MakeFrame(Base, body));

    // The first frequency exceeds the size of the decoding table.
    constexpr std::string_view BadTable("\x01\xfe\xc0\x01\x30\0\0\x02\x81\x08", 10);
    CheckDecodeError("base", MakeFrame("base", BadTable));
}

TEST(TFleaDeltaTest, LongGapsRepeatedEditsAndShortTails)
{
    TFastRng64 rng(311);
    std::string base(65536, 0);
    for (auto& ch : base) {
        ch = static_cast<char>(rng.GenRand());
    }

    EXPECT_FALSE(ComputePatch(base, base));
    for (ui32 width = 1; width <= 5; ++width) {
        auto value = base;
        for (ui32 i = 1024; i < 24576; i += 512) {
            value.replace(i, width, width, static_cast<char>(42));
        }
        value.replace(value.size() - width, width, width, static_cast<char>(1));
        value.insert(32768, base.substr(0, 2048));
        const auto patch = ComputePatch(base, value);
        ASSERT_TRUE(patch);
        ASSERT_GE(patch->size(), 2 + sizeof(ui64));
        ASSERT_EQ(patch->front(), '\x01');
        ASSERT_EQ(NDetail::FrameMode((*patch)[1]), NDetail::EMode::Quick);
        EXPECT_EQ(ApplyPatch(base, patch, value.size()), value);
        EXPECT_THROW(ApplyPatch(base, patch, value.size() - 1), TErrorException);
        EXPECT_THROW(ApplyPatch(value, patch, MaxValueSize), TErrorException);
        const auto frame = patch->substr(1, patch->size() - 1 - sizeof(ui64));
        EXPECT_EQ(MakeFrame(base, frame), *patch);
        for (size_t size = 0; size < frame.size(); ++size) {
            CheckDecodeError(base, MakeFrame(base, frame.substr(0, size)), value.size());
        }
        EXPECT_THROW(ApplyPatch(base, MakeFrame(base, frame + "x"), value.size()), TErrorException);
    }
}

TEST(TFleaDeltaTest, RandomEdits)
{
    TReallyFastRng32 random(731);
    for (int trial = 0; trial < 2048; ++trial) {
        SCOPED_TRACE(trial);
        const auto alphabet = 1u << (1 + trial % 8);
        std::string base(random.Uniform(4_KB), '\0');
        for (auto& byte : base) {
            byte = static_cast<char>(random.Uniform(alphabet));
        }

        auto value = base;
        for (int edit = 0; edit <= trial % 16; ++edit) {
            const auto pos = random.Uniform(value.size() + 1);
            const auto drop = random.Uniform(32);
            const auto add = random.Uniform(32);
            if (edit % 2) {
                value.replace(pos, drop, base, random.Uniform(base.size() + 1), add);
            } else {
                value.replace(pos, drop, add, static_cast<char>(random.Uniform(256)));
            }
        }

        CheckRoundTrip(base, value, {.MaxMatchProbes = 1 + trial % 256});
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta
