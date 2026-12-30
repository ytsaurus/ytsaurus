#include <yt/yt/flow/library/cpp/flea_delta/codec.h>
#include <yt/yt/flow/library/cpp/flea_delta/output.h>
#include <yt/yt/flow/library/cpp/flea_delta/private.h>

#include <yt/yt/flow/library/cpp/flea_delta/unittests/proto/current.pb.h>
#include <yt/yt/flow/library/cpp/flea_delta/unittests/proto/legacy.pb.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <library/cpp/yt/error/error.h>

#include <bit>
#include <initializer_list>
#include <limits>

namespace NYT::NFleaDelta::NTest {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

using namespace std::literals;
using google::protobuf::Descriptor;

void CheckRoundTrip(std::string_view base, std::string_view target, const Descriptor* descriptor = nullptr)
{
    for (auto mode : {EEncoderMode::Fast, EEncoderMode::Compact}) {
        auto patch = ComputePatch(base, target, {.Mode = mode, .Descriptor = descriptor});
        ASSERT_EQ(ApplyPatch(base, patch, target.size()), target);
    }
}

void ForceFields(std::string_view base, std::string_view value, const Descriptor* descriptor)
{
    const auto frame = NDetail::EncodeFields(base, value, MaxValueSize, {.Descriptor = descriptor}).Data;
    ASSERT_FALSE(frame.empty());
    NDetail::TOutput buffer(value.size());
    NDetail::DecodeFields(base, frame, buffer);
    ASSERT_EQ(std::move(buffer).Take(), value);
}

TEST(TFleaDeltaProtobufTest, ReadersMayUseDifferentSchemas)
{
    TLegacy legacy;
    legacy.set_id(0);
    legacy.set_state(LEGACY_READY);
    legacy.add_samples(-1);
    legacy.add_samples(0);
    legacy.SetExtension(extra, -103);
    legacy.AddExtension(more)->set_key(17);
    for (ui32 i = 0; i < 64; ++i) {
        auto* row = legacy.add_rows();
        row->set_key(i);
        row->set_stamp(42);
        row->add_values(i);
        row->set_payload(std::string(256, static_cast<char>(i)));
    }
    const auto base = legacy.SerializeAsString();
    TCurrent current;
    ASSERT_TRUE(current.ParseFromArray(base.data(), base.size()));
    current.set_id(std::numeric_limits<i64>::max());
    current.set_state(ARCHIVED);
    current.mutable_rows(2)->clear_stamp();
    current.mutable_rows(17)->set_stamp(0);
    current.mutable_rows(23)->add_weights(std::bit_cast<float>(0x7fc015dbu));
    current.set_weight(-0.0);
    current.add_errors(-7);
    current.add_offsets(-5);
    current.add_addresses(std::numeric_limits<i64>::min());
    current.mutable_row()->set_payload("new");
    (*current.mutable_index())["x"].set_key(4);
    const auto upgraded = current.SerializeAsString();
    ForceFields(base, upgraded, TCurrent::descriptor());
    ForceFields(upgraded, base, TLegacy::descriptor());

    for (const auto* desc : {TCurrent::descriptor(), TLegacy::descriptor(), TRow::descriptor()}) {
        CheckRoundTrip(base, upgraded, desc);
        CheckRoundTrip(upgraded, base, desc);
    }
    CheckRoundTrip(base, upgraded);
    const auto patch = ComputePatch(base, upgraded, {.Descriptor = TCurrent::descriptor()});
    TLegacy old;
    ASSERT_TRUE(old.ParseFromString(ApplyPatch(base, patch, upgraded.size())));
    EXPECT_EQ(old.GetExtension(extra), -103);
    EXPECT_EQ(old.GetExtension(more, 0).key(), 17u);
    EXPECT_FALSE(old.rows(2).has_stamp());
    EXPECT_EQ(old.rows(2).stamp(), 42u);
    EXPECT_TRUE(old.rows(17).has_stamp());
    EXPECT_EQ(old.rows(17).stamp(), 0u);
    EXPECT_FALSE(old.has_state());
}

TEST(TFleaDeltaProtobufTest, PhysicalOrderDuplicatesAndPackedForms)
{
    TCurrent first;
    first.set_id(3);
    first.set_counter(-99);
    first.set_name(std::string(511, 'p'));
    (*first.mutable_index())["duplicate"].set_key(2);
    TCurrent last;
    last.set_id(0);
    (*last.mutable_index())["duplicate"].set_key(7);
    const auto base = first.SerializeAsString();
    const auto target = "\x20\x03"s + base +
        "\x22\x02\x04\x05\x20\x06\x22\x01\x07"s +
        "\x4a\x02\x08\x20\x4a\x05\x15\x31\x00\x00\x00"s +
        last.SerializeAsString() + "\xed\x04\xaa\xbb\xcc\xdd"s;
    ForceFields(base, target, TCurrent::descriptor());
    CheckRoundTrip(base, target, TCurrent::descriptor());
    const auto patch = ComputePatch(base, target, {.Descriptor = TCurrent::descriptor()});
    TCurrent actual;
    ASSERT_TRUE(actual.ParseFromString(ApplyPatch(base, patch, target.size())));
    ASSERT_TRUE(actual.has_id());
    EXPECT_EQ(actual.id(), 0);
    ASSERT_TRUE(actual.has_row());
    EXPECT_EQ(actual.row().key(), 32u);
    EXPECT_EQ(actual.row().stamp(), 49u);
    ASSERT_EQ(actual.samples_size(), 5);
    EXPECT_EQ(actual.samples(3), 6);
    auto duplicateIt = actual.index().find("duplicate");
    ASSERT_NE(duplicateIt, actual.index().end());
    EXPECT_EQ(duplicateIt->second.key(), 7u);
}

TEST(TFleaDeltaProtobufTest, PreserveUnmodifiedProtobufFields)
{
    TCurrent source;
    source.set_id(42);
    source.set_name(std::string(8_KB, 'p'));
    const auto base = source.SerializeAsString();
    source.set_id(1234);
    source.set_enabled(true);
    const auto value = source.SerializeAsString();

    const auto bytes = NDetail::EncodeBytes(base, value, MaxValueSize);
    ASSERT_FALSE(bytes.empty());
    EXPECT_LT(bytes.size(), 64u);
    for (auto* descriptor : std::initializer_list<const Descriptor*>{nullptr, TCurrent::descriptor()}) {
        auto patch = ComputePatch(base, value, {.Mode = EEncoderMode::Compact, .Descriptor = descriptor});
        ASSERT_TRUE(patch);
        EXPECT_LE(patch->size(), bytes.size() + 1 + sizeof(ui64));
        EXPECT_EQ(ApplyPatch(base, patch, value.size()), value);
        EXPECT_THROW(ApplyPatch(base, patch, value.size() - 1), TErrorException);
    }
}

TEST(TFleaDeltaProtobufTest, LengthTransitionsAndColumnEdits)
{
    TCurrent data;
    for (ui32 i = 0; i < 32; ++i) {
        auto* row = data.add_rows();
        row->set_key(i + 1);
        row->set_stamp(17);
        for (ui32 j = 0; j < 20; ++j) {
            row->add_keys(200 + j);
            row->add_weights(static_cast<float>(i + j));
            row->add_metrics(ui64{1} << j);
        }
    }
    data.mutable_nested()->set_name(std::string(127, 's'));
    data.mutable_nested()->mutable_nested()->set_name(std::string(16383, 't'));
    const auto base = data.SerializeAsString();
    for (ui32 i = 0; i < 24; ++i) {
        auto* row = data.mutable_rows(i);
        row->set_stamp(177);
        row->set_keys(7, 42);
        row->set_weights(7, -0.0f);
        row->set_metrics(7, ~ui64{0});
    }
    data.mutable_rows()->SwapElements(6, 31);
    data.mutable_rows()->RemoveLast();
    data.mutable_nested()->set_name(std::string(128, 's'));
    data.mutable_nested()->mutable_nested()->set_name(std::string(16384, 't'));
    const auto target = data.SerializeAsString();
    ForceFields(base, target, TCurrent::descriptor());
    ForceFields(target, base, TCurrent::descriptor());
    CheckRoundTrip(base, target, TCurrent::descriptor());
    CheckRoundTrip(target, base, TCurrent::descriptor());
    auto patch = ComputePatch(
        base,
        target,
        {.Mode = EEncoderMode::Compact, .Descriptor = TCurrent::descriptor()});
    auto generic = ComputePatch(base, target, {.Mode = EEncoderMode::Compact});
    ASSERT_TRUE(patch);
    ASSERT_TRUE(generic);
    ASSERT_GE(patch->size(), 2 + sizeof(ui64));
    EXPECT_EQ(NDetail::FrameMode((*patch)[1]), NDetail::EMode::Fields);
    EXPECT_LT(patch->size(), generic->size());
}

TEST(TFleaDeltaProtobufTest, PackedVarintsAtFixedWidthBoundary)
{
    for (bool wide : {false, true}) {
        TCurrent current;
        auto* row = current.add_rows();
        for (ui64 i = 0; i < 64; ++i) {
            // Nine-byte unordered keys or two-byte increasing keys.
            row->add_keys(wide ? (ui64{1} << 56) + (i ^ 17) : 1024 + i * 8);
        }
        const auto base = current.SerializeAsString();
        for (int i = 0; i < row->keys_size(); i += 3) {
            row->set_keys(i, row->keys(i) + 1);
        }
        const auto value = current.SerializeAsString();
        const auto known = NDetail::EncodeFields(base, value, MaxValueSize, {.Descriptor = TCurrent::descriptor()});
        const auto inferred = NDetail::EncodeFields(base, value, MaxValueSize, {});
        ASSERT_FALSE(known.Data.empty());
        EXPECT_EQ(inferred.Data, known.Data);
        CheckRoundTrip(base, value);
    }
}

TEST(TFleaDeltaProtobufTest, PackedFieldMissingFromLegacyDescriptor)
{
    TCurrent data;
    for (int i = 0; i < 128; ++i) {
        data.add_offsets(i);
    }
    const auto base = data.SerializeAsString();
    for (int i = 0; i < 128; i += 4) {
        data.set_offsets(i, i + 1);
    }
    const auto value = data.SerializeAsString();
    const auto known = NDetail::EncodeFields(base, value, MaxValueSize, {.Descriptor = TCurrent::descriptor()});
    const auto unknown = NDetail::EncodeFields(base, value, MaxValueSize, {.Descriptor = TLegacy::descriptor()});
    ASSERT_FALSE(known.Data.empty());
    EXPECT_EQ(unknown.Data, known.Data);
    CheckRoundTrip(base, value, TLegacy::descriptor());
}

TEST(TFleaDeltaProtobufTest, DescriptorEnablesStructuralEditsInDefaultWriter)
{
    TProfile profile;
    for (int i = 0; i < 16; ++i) {
        auto* part = profile.add_parts();
        part->add_rows()->set_key(i);
        for (int j = 0; j < 32; ++j) {
            part->add_offsets(i * 100 + j);
            part->add_addresses(i * 1000 + j);
        }
    }
    const auto base = profile.SerializeAsString();
    for (auto& part : *profile.mutable_parts()) {
        part.mutable_offsets()->RemoveLast();
        part.mutable_addresses()->RemoveLast();
    }
    const auto target = profile.SerializeAsString();
    const auto patch = ComputePatch(base, target, {.Descriptor = TProfile::descriptor()});
    const auto plain = ComputePatch(base, target);
    ASSERT_TRUE(patch);
    ASSERT_TRUE(plain);
    ASSERT_GE(patch->size(), 2 + sizeof(ui64));
    EXPECT_EQ(NDetail::FrameMode((*patch)[1]), NDetail::EMode::Fields);
    EXPECT_LT(patch->size(), plain->size());
    EXPECT_EQ(ApplyPatch(base, patch, target.size()), target);
}

TEST(TFleaDeltaProtobufTest, InsertedRowsAreTemplatesForLaterRows)
{
    TCurrent profile;
    profile.set_id(73);
    profile.set_name(std::string(512, 'n'));
    const auto initial = profile.SerializeAsString();

    for (ui32 i = 0; i < 13; ++i) {
        auto* row = profile.add_rows();
        row->set_key(100 + i);
        row->set_stamp(64'000 + i);
        row->set_payload(std::string(i == 10 ? 4096 : 256, 'x'));
        for (ui32 j = 0; j < 32; ++j) {
            row->add_values(j == 6 ? i : j);
        }
    }
    const auto target = profile.SerializeAsString();
    TCurrent first;
    first.set_id(73);
    first.set_name(profile.name());
    *first.add_rows() = profile.rows(0);
    TCurrent last = first;
    *last.mutable_rows(0) = profile.rows(3);

    for (const auto& base : {TCurrent{}.SerializeAsString(), initial, first.SerializeAsString(), last.SerializeAsString()}) {
        ForceFields(base, target, TCurrent::descriptor());
        CheckRoundTrip(base, target, TCurrent::descriptor());
        CheckRoundTrip(base, target);
    }

    const auto patch = ComputePatch(
        initial,
        target,
        {.Mode = EEncoderMode::Compact, .Descriptor = TCurrent::descriptor()});
    ASSERT_TRUE(patch);
    EXPECT_LT(patch->size(), target.size() / 4);
}

TEST(TFleaDeltaProtobufTest, NewRunsMixedWithIndividualFields)
{
    const auto base = "\x08\x01\x28\x05"s;
    const auto target = "\x08\x01\x10\x02\x18\x04\x18\x08\x18\x08\x18\x09\x20\x01\x28\x05"s;
    ForceFields(base, target, TCurrent::descriptor());
    CheckRoundTrip(base, target);
}

TEST(TFleaDeltaProtobufTest, RepeatedUnknownFieldsAtLengthBoundaries)
{
    for (const auto& tag : {"r"s, "\x82\x01"s, "\xfa\x7f"s, "\x82\x80\x01"s}) {
        const auto row = tag + "\x7f"s + std::string(127, 'a');
        const auto longRow = tag + "\x80\x01"s + std::string(128, 'b');
        const auto base = row + row + tag + "\x00"s + longRow + row;
        const auto target = row + row + longRow + tag + "\x00"s + row;
        ForceFields(base, target, TLegacy::descriptor());
        CheckRoundTrip(base, target);
        for (const auto& tail : {tag, tag + "\x01"s, tag + "\x80"s, tag + "\x80\x00"s}) {
            EXPECT_TRUE(NDetail::EncodeFields(base, row + tail, MaxValueSize, {}).Data.empty());
        }
    }
}

TEST(TFleaDeltaProtobufTest, GroupsAndNonMinimalVarints)
{
    TLegacy legacy;
    legacy.mutable_history()->set_token(42);
    legacy.mutable_history()->add_rows()->set_payload(std::string(512, 'x'));
    const auto base = legacy.SerializeAsString();
    legacy.mutable_history()->set_token(555);
    const auto target = legacy.SerializeAsString() + "\x88\x00\x81\x00"s;
    EXPECT_TRUE(NDetail::EncodeFields(base, target, MaxValueSize, {.Descriptor = TLegacy::descriptor()}).Data.empty());
    CheckRoundTrip(base, target, TLegacy::descriptor());
    CheckRoundTrip(target, base);

    const auto number = "\x08\x01"s;
    for (const auto& other : {
            "\x08\x81\x00"s,
            "\x08\x81\x00\x11padding!"s,
            "\x88\x00\x01"s,
            "\x88\x80\x80\x80\x10\x01"s,
            "\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x03"s,
         }) {
        EXPECT_TRUE(NDetail::EncodeFields(number, other, MaxValueSize, {.Descriptor = TLegacy::descriptor()}).Data.empty());
        CheckRoundTrip(number, other, TLegacy::descriptor());
    }
}

TEST(TFleaDeltaProtobufTest, RecursionLimits)
{
    TCurrent deep;
    auto* leaf = &deep;
    for (size_t i = 0; i < 48; ++i) {
        leaf = leaf->mutable_nested();
    }
    leaf->set_id(15);
    const auto base = deep.SerializeAsString();
    leaf->set_id(24);
    const auto target = deep.SerializeAsString();
    EXPECT_TRUE(NDetail::EncodeFields(base, target, MaxValueSize, {.Descriptor = TCurrent::descriptor()}).Data.empty());
    CheckRoundTrip(base, target, TCurrent::descriptor());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NTest
