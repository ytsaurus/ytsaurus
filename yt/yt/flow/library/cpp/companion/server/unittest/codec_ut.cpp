#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/companion/server/codec.h>

#include <yt/yt/flow/library/cpp/companion/client/state_codec.h>

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/process_function/testing/entity_builders.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <util/generic/map.h>

#include <limits>

namespace NYT::NFlow::NCompanionServer {
namespace {

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

TStreamSpecsPtr MakeStreamSpecs(
    const TStreamId& streamId,
    TStreamSpecId specId,
    const NTableClient::TTableSchemaPtr& schema)
{
    auto streamSpec = New<TStreamSpec>();
    streamSpec->Schema = schema;
    THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>> streamSpecs;
    streamSpecs[streamId][specId] = std::move(streamSpec);
    return New<TStreamSpecs>(streamSpecs);
}

TEST(TCodecTest, ParsesMessagesTimersVisitsWatermarks)
{
    auto schema = NTesting::DefaultTestKeySchema();
    auto streamId = TStreamId("input");
    auto specs = MakeStreamSpecs(streamId, TStreamSpecId(5), schema);

    auto key = MakeKey(ui64{42});
    auto message = NTesting::MakeTestMessage(
        streamId,
        key,
        schema,
        [] (TMessageBuilder& builder) {
            builder.Payload().Set(ui64{42}, "key");
        });
    auto timer = NTesting::MakeTestTimer(key, TSystemTimestamp(1700000000));
    auto visit = NTesting::MakeTestVisit(key, streamId);

    NProto::NCompanion::TReqProcessBatch request;
    {
        auto* protoMessage = request.add_messages();
        ToProto(protoMessage->mutable_message(), *message, specs);
        ToProto(protoMessage->mutable_key(), message->Key);
        ToProto(request.add_timers(), *timer);
        ToProto(request.add_visits(), static_cast<const TVisit&>(*visit));
        auto* protoWatermark = request.add_watermarks();
        protoWatermark->set_stream_id("input");
        protoWatermark->set_watermark(123);
        protoWatermark->set_system_watermark(124);
        request.set_current_timestamp(456);
        request.set_epoch_unique_seq_no(789);
    }

    auto input = ParseProcessBatchRequest(request, specs, schema);

    ASSERT_EQ(std::ssize(input.Messages), 1);
    const auto& parsedMessage = input.Messages[0];
    EXPECT_EQ(parsedMessage->MessageId, message->MessageId);
    EXPECT_EQ(parsedMessage->StreamId, streamId);
    EXPECT_EQ(parsedMessage->Key, key);
    EXPECT_EQ(GetColumnValue<ui64>(parsedMessage, "key"), ui64{42});

    ASSERT_EQ(std::ssize(input.Timers), 1);
    EXPECT_EQ(input.Timers[0]->TriggerTimestamp, TSystemTimestamp(1700000000));
    EXPECT_EQ(input.Timers[0]->Key, key);
    // The wire timer carries no key schema; the parser installs the
    // computation's group-by schema.
    EXPECT_EQ(input.Timers[0]->KeySchema, schema);

    ASSERT_EQ(std::ssize(input.Visits), 1);
    EXPECT_EQ(input.Visits[0]->Key, key);
    // The wire visit carries no alignment timestamp; the parser substitutes
    // the system timestamp.
    EXPECT_EQ(input.Visits[0]->AlignmentTimestamp, input.Visits[0]->SystemTimestamp);

    ASSERT_EQ(std::ssize(input.Watermarks), 1);
    EXPECT_EQ(input.Watermarks[TStreamId("input")].EventWatermark, TSystemTimestamp(123));
    EXPECT_EQ(input.Watermarks[TStreamId("input")].SystemWatermark, TSystemTimestamp(124));
    EXPECT_EQ(input.CurrentTimestamp, TSystemTimestamp(456));
    EXPECT_EQ(input.EpochUniqueSeqNo, TUniqueSeqNo(789));
}

TEST(TCodecTest, EpochStateAbsentFromRequest)
{
    auto schema = NTesting::DefaultTestKeySchema();
    auto specs = MakeStreamSpecs(TStreamId("input"), TStreamSpecId(5), schema);

    auto input = ParseProcessBatchRequest(NProto::NCompanion::TReqProcessBatch(), specs, schema);

    EXPECT_FALSE(input.CurrentTimestamp);
    EXPECT_FALSE(input.EpochUniqueSeqNo);
}

TEST(TCodecTest, ParsesStates)
{
    auto key = MakeKey(ui64{7});
    auto stateSchema = NTesting::DefaultTestKeySchema();

    TPayloadBuilder payloadBuilder(stateSchema);
    payloadBuilder.Set(ui64{7}, "key");
    auto payload = payloadBuilder.Finish();

    NProto::NCompanion::TReqProcessBatch request;
    {
        auto* internalState = request.add_internal_states();
        internalState->set_name("counter");
        auto* internalItem = internalState->add_stateitems();
        ToProto(internalItem->mutable_key(), key);
        internalItem->set_reset(false);
        internalItem->set_state("raw_bytes");

        auto* externalState = request.add_external_states();
        externalState->set_name("profile");
        externalState->set_schema(ToProto(NYson::ConvertToYsonString(stateSchema)));
        auto* externalItem = externalState->add_stateitems();
        ToProto(externalItem->mutable_key(), key);
        externalItem->set_reset(false);
        externalItem->set_state(ToProto<TProtobufString>(payload));

        auto* joinedState = request.add_joined_external_states();
        joinedState->set_name("joined");
        joinedState->set_schema(ToProto(NYson::ConvertToYsonString(stateSchema)));
    }

    auto input = ParseProcessBatchRequest(request, nullptr, NTesting::DefaultTestKeySchema());

    ASSERT_TRUE(input.InternalStates.contains("counter"));
    const auto& internalHolder = input.InternalStates["counter"];
    ASSERT_EQ(std::ssize(internalHolder.StateItems), 1);
    EXPECT_EQ(internalHolder.StateItems[0].Key, key);
    EXPECT_FALSE(internalHolder.StateItems[0].Reset);
    EXPECT_EQ(internalHolder.StateItems[0].State, "raw_bytes");

    ASSERT_TRUE(input.ExternalStates.contains("profile"));
    const auto& externalHolder = input.ExternalStates["profile"];
    ASSERT_TRUE(externalHolder.Schema);
    ASSERT_EQ(std::ssize(externalHolder.StateItems), 1);
    EXPECT_EQ(
        GetColumnValue<ui64>(externalHolder.StateItems[0].State, 0),
        ui64{7});

    ASSERT_TRUE(input.JoinedExternalStates.contains("joined"));
    EXPECT_TRUE(input.JoinedExternalStates["joined"].StateItems.empty());
}

TEST(TCodecTest, DuplicateStateNameThrows)
{
    NProto::NCompanion::TReqProcessBatch request;
    request.add_internal_states()->set_name("counter");
    request.add_internal_states()->set_name("counter");
    EXPECT_THROW_WITH_SUBSTRING(
        ParseProcessBatchRequest(request, nullptr, NTesting::DefaultTestKeySchema()),
        "Duplicate state");
}

TEST(TCodecTest, SerializesResponseGroups)
{
    auto schema = NTesting::DefaultTestKeySchema();
    auto streamId = TStreamId("output");
    auto specs = MakeStreamSpecs(streamId, TStreamSpecId(9), schema);

    auto message = NTesting::MakeTestRawMessage(
        streamId,
        schema,
        [] (TMessageBuilder& builder) {
            builder.Payload().Set(ui64{1}, "key");
        });

    std::vector<TOutputGroup> groups;
    auto& group = groups.emplace_back();
    group.Messages.push_back(message);
    group.Distribute = {false};
    group.MessageIdSuffixes = {TOutputMessageIdSuffix::FromUserDefined("semantic-key")};
    group.Timers.push_back(NCompanion::TNewTimer{
        .TriggerTimestamp = TSystemTimestamp(100),
        .EventTimestamp = TSystemTimestamp(50),
        .StreamId = TStreamId("timer_stream"),
    });
    group.ParentIds.push_back(TMessageId("parent-1"));

    NProto::NCompanion::TResponseData data;
    SerializeProcessBatchResponse(&data, groups, {}, {}, specs);

    ASSERT_EQ(data.output_size(), 1);
    const auto& protoGroup = data.output(0);
    ASSERT_EQ(protoGroup.messages_size(), 1);
    EXPECT_EQ(protoGroup.messages(0).stream_spec_id(), 9);
    ASSERT_EQ(protoGroup.distribute_size(), 1);
    EXPECT_FALSE(protoGroup.distribute(0));
    ASSERT_EQ(protoGroup.message_id_suffixes_size(), 1);
    EXPECT_EQ(
        protoGroup.message_id_suffixes(0).mode(),
        NProto::NCompanion::TMessageIdSuffix::MIS_USER_DEFINED);
    EXPECT_EQ(protoGroup.message_id_suffixes(0).user_defined(), "semantic-key");
    ASSERT_EQ(protoGroup.timers_size(), 1);
    EXPECT_EQ(protoGroup.timers(0).trigger_timestamp(), ui64{100});
    EXPECT_EQ(protoGroup.timers(0).event_timestamp(), ui64{50});
    EXPECT_EQ(protoGroup.timers(0).stream_id(), "timer_stream");
    ASSERT_EQ(protoGroup.parent_ids_size(), 1);
    EXPECT_EQ(protoGroup.parent_ids(0), "parent-1");
}

TEST(TCodecTest, MessagesAndStatesShareResponseAttachment)
{
    auto schema = NTesting::DefaultTestKeySchema();
    auto streamId = TStreamId("output");
    auto specs = MakeStreamSpecs(streamId, TStreamSpecId(9), schema);
    std::vector<TOutputGroup> groups;
    for (ui64 key : {1, 2}) {
        auto& group = groups.emplace_back();
        group.Messages.push_back(NTesting::MakeTestRawMessage(streamId, schema, [key] (TMessageBuilder& builder) {
            builder.Payload().Set(key, "key");
        }));
        group.Distribute = {true};
        group.ParentIds.push_back(TMessageId(Format("parent-%v", key)));
    }

    NCompanion::TStateHolder<std::string> internal{
        .StateName = "counter",
        .StateItems = {{.Key = MakeKey(ui64{1}), .State = "bytes"}},
    };
    NCompanion::TStateHolder<TPayload> external{
        .StateName = "profile",
        .StateItems = {{.Key = MakeKey(ui64{2}), .State = groups[1].Messages[0].Payload}},
    };

    NProto::NCompanion::TResponseData data;
    std::vector<TSharedRef> attachments;
    SerializeProcessBatchResponse(&data, groups, {internal}, {external}, specs, &attachments);

    ASSERT_TRUE(data.IsInitialized());
    ASSERT_EQ(attachments.size(), 1u);
    ASSERT_EQ(data.output_size(), 2);
    for (int index = 0; index < data.output_size(); ++index) {
        const auto& group = data.output(index);
        ASSERT_EQ(group.messages_size(), 1);
        ASSERT_EQ(group.message_payload_attachments_size(), 1);
        EXPECT_TRUE(group.messages(0).payload().empty());
        auto message = NCompanion::DecodeBatchMessage(
            group.messages(0),
            specs,
            attachments,
            &group.message_payload_attachments(0));
        EXPECT_EQ(message.Payload, groups[index].Messages[0].Payload);
    }

    ASSERT_EQ(data.internal_states_size(), 1);
    ASSERT_EQ(data.internal_states(0).stateitems_size(), 1);
    ASSERT_TRUE(data.internal_states(0).stateitems(0).has_state_attachment());
    auto counter = NCompanion::ParseStateHolder<std::string>(
        data.internal_states(0),
        NCompanion::EStateDirection::Response,
        &attachments);
    EXPECT_EQ(counter.StateItems.at(0).State, "bytes");

    ASSERT_EQ(data.external_states_size(), 1);
    ASSERT_EQ(data.external_states(0).stateitems_size(), 1);
    ASSERT_TRUE(data.external_states(0).stateitems(0).has_state_attachment());
    auto profile = NCompanion::ParseStateHolder<TSharedRef>(
        data.external_states(0),
        NCompanion::EStateDirection::Response,
        &attachments);
    EXPECT_EQ(profile.StateItems.at(0).State.ToStringBuf(), ToProto<TProtobufString>(external.StateItems[0].State));
}

TEST(TCodecTest, DistributeOmittedWhenAllTrue)
{
    auto schema = NTesting::DefaultTestKeySchema();
    auto streamId = TStreamId("output");
    auto specs = MakeStreamSpecs(streamId, TStreamSpecId(9), schema);

    std::vector<TOutputGroup> groups;
    auto& group = groups.emplace_back();
    group.Messages.push_back(NTesting::MakeTestRawMessage(
        streamId,
        schema,
        [] (TMessageBuilder& builder) {
            builder.Payload().Set(ui64{1}, "key");
        }));
    group.Distribute = {true};
    group.MessageIdSuffixes = {TOutputMessageIdSuffix::FromSequenceNumber()};
    group.ParentIds.push_back(TMessageId("parent-1"));

    NProto::NCompanion::TResponseData data;
    SerializeProcessBatchResponse(&data, groups, {}, {}, specs);
    EXPECT_EQ(data.output(0).distribute_size(), 0);
    EXPECT_EQ(data.output(0).message_id_suffixes_size(), 0);
}

TEST(TCodecTest, EmptyParentIdsThrow)
{
    std::vector<TOutputGroup> groups;
    groups.emplace_back();

    NProto::NCompanion::TResponseData data;
    EXPECT_THROW_WITH_SUBSTRING(
        SerializeProcessBatchResponse(&data, groups, {}, {}, nullptr),
        "without parent ids");
}

TEST(TCodecTest, SerializesModifiedStates)
{
    auto key = MakeKey(ui64{3});

    std::vector<NCompanion::TStateHolder<std::string>> internalStates;
    auto& holder = internalStates.emplace_back();
    holder.StateName = "counter";
    holder.StateItems.push_back({.Key = key, .Reset = false, .State = "value"});
    holder.StateItems.push_back({.Key = key, .Reset = true, .State = {}});

    NProto::NCompanion::TResponseData data;
    SerializeProcessBatchResponse(&data, {}, internalStates, {}, nullptr);

    ASSERT_EQ(data.internal_states_size(), 1);
    const auto& protoState = data.internal_states(0);
    EXPECT_EQ(protoState.name(), "counter");
    ASSERT_EQ(protoState.stateitems_size(), 2);
    EXPECT_FALSE(protoState.stateitems(0).reset());
    EXPECT_EQ(protoState.stateitems(0).state(), "value");
    EXPECT_TRUE(protoState.stateitems(1).reset());
}

TEST(TCodecTest, NonResetEmptyStateThrows)
{
    std::vector<NCompanion::TStateHolder<std::string>> internalStates;
    auto& holder = internalStates.emplace_back();
    holder.StateName = "counter";
    holder.StateItems.push_back({.Key = MakeKey(ui64{3}), .Reset = false, .State = {}});

    NProto::NCompanion::TResponseData data;
    EXPECT_THROW_WITH_SUBSTRING(
        SerializeProcessBatchResponse(&data, {}, internalStates, {}, nullptr),
        "Empty state value");
}

TEST(TCodecTest, ValidatesOrderedSourceOffsets)
{
    TOrderedSourceReadRequest request{
        .FromOffset = 10,
        .UntilOffsetExclusive = 15,
        .MaxRows = 3,
        .MaxBytes = 1024,
    };
    auto serialize = [&] (std::initializer_list<i64> offsets) {
        TOrderedSourceReadBatch batch;
        for (auto offset : offsets) {
            batch.Records.push_back({.Offset = offset});
        }
        NProto::NCompanion::TRspOrderedSourceExecute response;
        SerializeOrderedSourceRead(&response, request, batch);
        return response;
    };

    // Trimming can advance the first available offset.
    auto response = serialize({12, 13, 14});
    ASSERT_EQ(response.read().records_size(), 3);
    EXPECT_EQ(response.read().records(0).offset(), 12);
    EXPECT_THROW_WITH_SUBSTRING(serialize({9}), "outside the requested range");
    EXPECT_THROW_WITH_SUBSTRING(serialize({14, 15}), "outside the requested range");
    EXPECT_THROW_WITH_SUBSTRING(serialize({16}), "outside the requested range");
    EXPECT_THROW_WITH_SUBSTRING(serialize({10, 12}), "noncontiguous");
    EXPECT_THROW_WITH_SUBSTRING(serialize({10, 10}), "noncontiguous");
    EXPECT_THROW_WITH_SUBSTRING(serialize({12, 11}), "noncontiguous");

    request.UntilOffsetExclusive.reset();
    constexpr auto MaxOffset = std::numeric_limits<i64>::max();
    EXPECT_THROW_WITH_SUBSTRING(serialize({MaxOffset, MaxOffset}), "noncontiguous");
}

TEST(TCodecTest, KeepsLongestReadPrefixWithinWireLimit)
{
    using namespace NTableClient;

    const auto requestId = TGuid::Create();
    TOrderedSourceReadRequest request{.MaxRows = 4, .MaxBytes = 1_MB};
    auto makePayload = [] (size_t length) {
        return TPayload(MakeCompactUnversionedOwningRow(i64{-129}, ui64{16384}, 0.25, true, std::string(length, 'x')));
    };
    const TOrderedSourceReadBatch batch{
        .Schema = New<TTableSchema>(std::vector{
            TColumnSchema("a", EValueType::Int64),
            TColumnSchema("b", EValueType::Uint64),
            TColumnSchema("c", EValueType::Double),
            TColumnSchema("d", EValueType::Boolean),
            TColumnSchema("e", EValueType::String),
        }),
        .Records = {
            {.Offset = 127, .WriteTimeMilliseconds = 100123, .Payload = makePayload(1)},
            {.Offset = 128, .EventWatermark = TSystemTimestamp(1234)},
            {.Offset = 129, .Payload = makePayload(128)},
            {.Offset = 130, .Payload = makePayload(32_KB)},
        },
    };
    auto serialize = [&] (size_t wireLimit) {
        NProto::NCompanion::TRspOrderedSourceExecute response;
        ToProto(response.mutable_request_id(), requestId);
        response.set_replay_stable(true);
        SerializeOrderedSourceRead(&response, request, batch, wireLimit);
        return response;
    };

    auto expected = serialize(1_MB);
    ASSERT_EQ(expected.read().records_size(), 4);
    ASSERT_TRUE(expected.read().has_schema());

    // Both payloads fit individually. The second crosses the cumulative limit.
    request.MaxBytes = expected.read().records(0).payload().size() + expected.read().records(2).payload().size() - 1;
    auto limited = serialize(1_MB);
    ASSERT_EQ(limited.read().records_size(), 3);
    for (int index = 0; index < 3; ++index) {
        EXPECT_EQ(limited.read().records(index).offset(), 127 + index);
    }
    request.MaxBytes = 1_MB;

    // Compare the predicted boundaries with actual protobuf sizes, including changes in varint widths.
    while (!expected.read().records().empty()) {
        auto limit = expected.ByteSizeLong();
        EXPECT_EQ(serialize(limit).SerializeAsString(), expected.SerializeAsString());
        expected.mutable_read()->mutable_records()->RemoveLast();
        if (expected.read().records().empty()) {
            EXPECT_THROW_WITH_SUBSTRING(serialize(limit - 1), "wire size limit");
        } else {
            EXPECT_EQ(serialize(limit - 1).SerializeAsString(), expected.SerializeAsString());
        }
    }
}

TEST(TCodecTest, StoresCompactNumericPayloadsWithoutReservingUpperBound)
{
    using namespace NTableClient;

    TCompactUnversionedOwningRow row(/*count*/ 100, /*stringDataSize*/ 0, [] (TMutableUnversionedRow values) {
        int columnId = 0;
        for (auto& value : values.Elements()) {
            value = MakeUnversionedInt64Value(1, columnId++);
        }
    });
    const auto expected = SerializeToString(row.Get());
    const TOrderedSourceReadRequest request{.MaxRows = 100, .MaxBytes = 1_MB};
    TOrderedSourceReadBatch batch;
    for (int index = 0; index < request.MaxRows; ++index) {
        batch.Records.push_back({.Offset = index, .Payload = TPayload(row)});
    }

    NProto::NCompanion::TRspOrderedSourceExecute response;
    SerializeOrderedSourceRead(&response, request, batch);
    ASSERT_EQ(response.read().records_size(), request.MaxRows);
    for (const auto& record : response.read().records()) {
        EXPECT_EQ(record.payload(), expected);
        EXPECT_LT(record.payload().capacity(), 2 * expected.size());
    }

    // The upper bound for the last row exceeds the remaining budget even at an exact fit.
    const auto limit = response.ByteSizeLong();
    NProto::NCompanion::TRspOrderedSourceExecute exact;
    SerializeOrderedSourceRead(&exact, request, batch, limit);
    EXPECT_EQ(exact.read().SerializeAsString(), response.read().SerializeAsString());
    NProto::NCompanion::TRspOrderedSourceExecute shorter;
    SerializeOrderedSourceRead(&shorter, request, batch, limit - 1);
    EXPECT_EQ(shorter.read().records_size(), request.MaxRows - 1);
}

TEST(TCodecTest, PreservesEmptyPayloadsBetweenOrderedSourceRows)
{
    const TOrderedSourceReadRequest request{.MaxRows = 5, .MaxBytes = 1_MB};
    const TOrderedSourceReadBatch batch{
        .Records = {
            {.Offset = 1, .Payload = TPayload(MakeCompactUnversionedOwningRow(i64{1}, i64{2}))},
            {.Offset = 2, .Payload = TPayload{}},
            {.Offset = 3},
            {.Offset = 4, .Payload = TPayload(MakeCompactUnversionedOwningRow())},
            {.Offset = 5, .Payload = TPayload(MakeCompactUnversionedOwningRow(std::string(32_KB, 'x')))},
        },
    };
    NProto::NCompanion::TRspOrderedSourceExecute response;
    SerializeOrderedSourceRead(&response, request, batch);
    ASSERT_EQ(response.read().records_size(), request.MaxRows);
    for (int index = 0; index < request.MaxRows; ++index) {
        const auto& input = batch.Records[index];
        const auto& output = response.read().records(index);
        EXPECT_EQ(output.has_payload(), input.Payload.has_value());
        EXPECT_EQ(output.heartbeat(), !input.Payload);
        if (input.Payload) {
            EXPECT_EQ(output.payload(), ToProto<TProtobufString>(*input.Payload));
        }
    }
}

TEST(TCodecTest, SkipsOversizedSuffixBeforeCopyingPayloadOrCheckingOffset)
{
    const TOrderedSourceReadRequest request{.MaxRows = 2, .MaxBytes = 1_MB};
    const TOrderedSourceReadBatch batch{
        .Records = {
            {.Offset = 1},
            {.Offset = 3, .Payload = TPayload(MakeCompactUnversionedOwningRow(std::string(64_KB, 'x')))},
        },
    };
    NProto::NCompanion::TRspOrderedSourceExecute response;
    ToProto(response.mutable_request_id(), TGuid::Create());
    SerializeOrderedSourceRead(&response, request, batch, /*wireLimit*/ 1_KB);
    ASSERT_EQ(response.read().records_size(), 1);
    EXPECT_EQ(response.read().records(0).offset(), 1);
    EXPECT_LT(response.SpaceUsedLong(), 64_KB);
}

TEST(TCodecTest, BoundsErrorWithoutDroppingOrdinaryDiagnostics)
{
    NProto::NCompanion::TRspOrderedSourceExecute response;
    const auto requestId = TGuid::Create();
    ToProto(response.mutable_request_id(), requestId);
    ToProto(response.mutable_error(), TError("Read failed").With("offset", 42));
    const auto original = response.SerializeAsString();
    const auto limit = original.size();
    LimitConnectorResponseSize(&response, limit);
    EXPECT_EQ(response.SerializeAsString(), original);

    response.mutable_error()->set_message(std::string(limit, 'x'));
    LimitConnectorResponseSize(&response, limit);
    ASSERT_TRUE(response.has_error());
    EXPECT_TRUE(response.IsInitialized());
    EXPECT_EQ(FromProto<TGuid>(response.request_id()), requestId);
    EXPECT_LE(response.ByteSizeLong(), limit);
    EXPECT_THAT(response.error().message(), testing::HasSubstr("wire size limit"));
    EXPECT_FALSE(response.error().has_attributes());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanionServer
