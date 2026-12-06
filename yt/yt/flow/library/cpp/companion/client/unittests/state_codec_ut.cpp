#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>
#include <yt/yt/flow/library/cpp/companion/client/state_codec.h>

#include <yt/yt/flow/library/cpp/companion/proto/companion_service.pb.h>

#include <yt/yt/flow/library/cpp/common/key.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <library/cpp/yt/misc/cast.h>

namespace NYT::NFlow::NCompanion {
namespace {

////////////////////////////////////////////////////////////////////////////////

TKey MakeTestKey()
{
    return MakeKey(ui64{42});
}

NProto::NCompanion::TState MakeProtoState(
    TStringBuf name,
    bool reset,
    TStringBuf payload,
    std::optional<EStateFormat> format = std::nullopt)
{
    NProto::NCompanion::TState protoState;
    protoState.set_name(TProtobufString(name));
    if (format) {
        protoState.set_format(ToUnderlying(*format));
    }
    auto* protoItem = protoState.add_stateitems();
    NYT::ToProto(protoItem->mutable_key(), MakeTestKey());
    protoItem->set_reset(reset);
    if (!reset) {
        protoItem->set_state(TProtobufString(payload));
    }
    return protoState;
}

////////////////////////////////////////////////////////////////////////////////

TEST(TStateCodecTest, ParseNonResetEmptyPayloadThrows)
{
    auto protoState = MakeProtoState("counter", /*reset*/ false, /*payload*/ "");
    EXPECT_THROW_WITH_SUBSTRING(
        ParseStateHolder<std::string>(protoState, EStateDirection::Response),
        "Empty state value");
}

TEST(TStateCodecTest, ParseAcceptsEmptyPayloadInRequest)
{
    auto protoState = MakeProtoState("counter", /*reset*/ false, /*payload*/ "");
    auto holder = ParseStateHolder<std::string>(protoState, EStateDirection::Request);
    ASSERT_EQ(std::ssize(holder.StateItems), 1);
    EXPECT_TRUE(holder.StateItems[0].State.empty());
}

TEST(TStateCodecTest, ParseAcceptsEmptyPayloadOnReset)
{
    auto protoState = MakeProtoState("counter", /*reset*/ true, /*payload*/ "");
    auto holder = ParseStateHolder<std::string>(protoState, EStateDirection::Response);
    ASSERT_EQ(std::ssize(holder.StateItems), 1);
    EXPECT_TRUE(holder.StateItems[0].Reset);
}

TEST(TStateCodecTest, ParseAcceptsEmptyProtoPayload)
{
    // The exemption is keyed on the format carried by the wire message, not on
    // the receiver's own knowledge of the state; internal states never set a
    // format and thus can never take it.
    auto protoState = MakeProtoState(
        "profile",
        /*reset*/ false,
        /*payload*/ "",
        EStateFormat::Proto);
    auto holder = ParseStateHolder<TSharedRef>(protoState, EStateDirection::Response);
    EXPECT_EQ(holder.Format, EStateFormat::Proto);
    ASSERT_EQ(std::ssize(holder.StateItems), 1);
    EXPECT_TRUE(holder.StateItems[0].State.Empty());
}

TEST(TStateCodecTest, ParseKeepsNonEmptyPayload)
{
    auto protoState = MakeProtoState("counter", /*reset*/ false, /*payload*/ "payload");
    auto holder = ParseStateHolder<std::string>(protoState, EStateDirection::Response);
    EXPECT_EQ(holder.StateName, "counter");
    ASSERT_EQ(std::ssize(holder.StateItems), 1);
    EXPECT_EQ(holder.StateItems[0].Key, MakeTestKey());
    EXPECT_FALSE(holder.StateItems[0].Reset);
    EXPECT_EQ(holder.StateItems[0].State, "payload");
}

////////////////////////////////////////////////////////////////////////////////

TEST(TCompanionBatchCodecTest, ChecksTotalSizeAndSlice)
{
    std::vector<TSharedRef> attachments;
    NProto::NCompanion::TAttachmentSlice slice;
    AddBatchAttachment(&attachments, &slice, TSharedRef::FromString(std::string("bytes")));

    EXPECT_NO_THROW(ValidateCompanionBatchRpcSize(3, attachments, 8));
    EXPECT_THROW_WITH_SUBSTRING(
        ValidateCompanionBatchRpcSize(4, attachments, 8),
        "exceeds its size limit (9 > 8 bytes)");

    auto incompleteSlice = slice;
    incompleteSlice.clear_attachment_index();
    EXPECT_THROW_WITH_ERROR_CODE(GetBatchAttachment(attachments, incompleteSlice), NRpc::EErrorCode::ProtocolError);
    incompleteSlice = slice;
    incompleteSlice.clear_offset();
    EXPECT_THROW_WITH_ERROR_CODE(GetBatchAttachment(attachments, incompleteSlice), NRpc::EErrorCode::ProtocolError);
    incompleteSlice = slice;
    incompleteSlice.clear_length();
    EXPECT_THROW_WITH_ERROR_CODE(GetBatchAttachment(attachments, incompleteSlice), NRpc::EErrorCode::ProtocolError);

    auto emptySlice = slice;
    emptySlice.set_length(0);
    EXPECT_TRUE(GetBatchAttachment(attachments, emptySlice).Empty());

    slice.set_offset(1);
    slice.set_length(2);
    auto payload = GetBatchAttachment(attachments, slice);
    EXPECT_EQ(std::string_view(payload.Begin(), payload.Size()), "yt");

    slice.set_length(5);
    EXPECT_THROW_WITH_SUBSTRING(
        GetBatchAttachment(attachments, slice),
        "attachment slice is out of range");

    slice.set_attachment_index(1);
    EXPECT_THROW_WITH_SUBSTRING(
        GetBatchAttachment(attachments, slice),
        "attachment index 1 is out of range");
}

TEST(TCompanionBatchCodecTest, SharesPreEncodedStateAndPreservesEmptyValue)
{
    auto payload = TSharedRef::FromString(std::string("value"));
    auto state = TStateHolder<TSharedRef>{
        .StateName = "external",
        .StateItems = {
            {.Key = MakeKey(ui64{1}), .State = payload},
            {.Key = MakeKey(ui64{2}), .State = TSharedRef::MakeEmpty()},
            {.Key = MakeKey(ui64{3}), .Reset = true},
        },
        .Format = EStateFormat::Proto,
    };
    NProto::NCompanion::TState protoState;
    std::vector<TSharedRef> attachments;
    SerializeStateHolder(&protoState, state, EStateDirection::Response, &attachments);

    ASSERT_EQ(attachments.size(), 2u);
    EXPECT_EQ(attachments[0].Begin(), payload.Begin());
    ASSERT_TRUE(protoState.stateitems(0).has_state_attachment());
    EXPECT_FALSE(protoState.stateitems(0).has_state());
    EXPECT_FALSE(protoState.stateitems(2).has_state_attachment());

    auto decoded = ParseStateHolder<TSharedRef>(protoState, EStateDirection::Response, &attachments);
    ASSERT_EQ(decoded.StateItems.size(), 3u);
    EXPECT_EQ(decoded.StateItems[0].State.Begin(), payload.Begin());
    EXPECT_FALSE(decoded.StateItems[1].Reset);
    EXPECT_TRUE(decoded.StateItems[1].State.Empty());
    EXPECT_TRUE(decoded.StateItems[2].Reset);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanion
