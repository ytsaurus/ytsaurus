#include <yt/yt/flow/library/cpp/worker/input_buffer_detail.h>

#include <yt/yt/flow/library/cpp/buffers/epoch_cycle_tracker.h>
#include <yt/yt/flow/library/cpp/buffers/offered_rate_estimator.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>

#include <yt/yt/core/test_framework/framework.h>

#include <util/random/fast.h>

namespace NYT::NFlow::NWorker {
namespace {

using TStreamState = TInputBuffer::TStreamState;
using TConnectionState = TInputBuffer::TConnectionState;

NFlow::TStreamLimitUsageStatePtr MakeLimitState(i64 inflatedLimitBytes)
{
    auto state = New<NFlow::TStreamLimitUsageState>();
    state->SetLimitBytes(inflatedLimitBytes);
    return state;
}

////////////////////////////////////////////////////////////////////////////////

TEST(TInputBufferConnectionStateTest, Acquire)
{
    auto connectionState = TConnectionState{
        .UpdateEpoch = 0,
        .Offer = {{TSystemTimestamp(10), 800}, {TSystemTimestamp(9), 400}, {TSystemTimestamp(6), 200}, {TSystemTimestamp(5), 100}},
        .FreshOffer = true,
        .InflatedByteLimit = 900,
    };

    connectionState.Acquire(130);
    ASSERT_EQ(770, connectionState.InflatedByteLimit);
    ASSERT_FALSE(connectionState.FreshOffer);
    ASSERT_EQ(170, connectionState.Offer.back().second);

    connectionState.Acquire(10000);
    ASSERT_TRUE(connectionState.Offer.empty());
    ASSERT_LE(connectionState.InflatedByteLimit, 0);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TInputBufferRecalculateStreamLimitsTest, Empty)
{
    TStreamState streamState = {
        .ConnectionStates = {},
        .RecalculateCounter = 0,
        .Epoch = 1,
        .LimitUsageState = MakeLimitState(1000),
    };
    TInputBuffer::RecalculateStreamLimits(streamState);
    EXPECT_EQ(2, streamState.Epoch);
    EXPECT_EQ(0, streamState.RecalculateCounter);
}

TEST(TInputBufferRecalculateStreamLimitsTest, Trivial)
{
    auto connectionId = TGuid::Create();
    TStreamState streamState = {
        .ConnectionStates = {
            {
                connectionId,
                TConnectionState{
                    .UpdateEpoch = 0,
                    .Offer = {},
                    .FreshOffer = true,
                    .InflatedByteLimit = 0,
                },
            },
        },
        .RecalculateCounter = 0,
        .Epoch = 1,
        .LimitUsageState = MakeLimitState(1000),
    };
    TInputBuffer::RecalculateStreamLimits(streamState);
    EXPECT_EQ(900, streamState.ConnectionStates.at(connectionId).InflatedByteLimit);
    EXPECT_EQ(2, streamState.Epoch);
    EXPECT_EQ(1, streamState.RecalculateCounter);
}

TEST(TInputBufferRecalculateStreamLimitsTest, Fresh)
{
    for (auto [freshOffer, expectedByteLimit] : std::vector<std::pair<bool, i64>>{{true, 200}, {false, 90}}) {
        auto connectionId = TGuid::Create();
        TStreamState streamState = {
            .ConnectionStates = {
                {
                    connectionId,
                    TConnectionState{
                        .UpdateEpoch = 0,
                        .Offer = {{TSystemTimestamp(6), 200}},
                        .FreshOffer = freshOffer,
                    },
                },
            },
            .RecalculateCounter = 0,
            .LimitUsageState = MakeLimitState(100),
        };
        TInputBuffer::RecalculateStreamLimits(streamState);
        EXPECT_EQ(expectedByteLimit, streamState.ConnectionStates.at(connectionId).InflatedByteLimit);
    }
}

TEST(TInputBufferRecalculateStreamLimitsTest, MinimalLimitGrantsFreshOfferToEmptyBuffer)
{
    auto connectionId = TGuid::Create();
    TStreamState streamState = {
        .ConnectionStates = {
            {
                connectionId,
                TConnectionState{
                    .UpdateEpoch = 0,
                    .Offer = {{TSystemTimestamp(6), 200}},
                    .FreshOffer = true,
                },
            },
        },
        .RecalculateCounter = 0,
        .LimitUsageState = MakeLimitState(1),
    };
    TInputBuffer::RecalculateStreamLimits(streamState);
    EXPECT_EQ(200, streamState.ConnectionStates.at(connectionId).InflatedByteLimit);

    // A non-empty buffer grants no credit until it drains.
    streamState.Usage.CumulativeByteIn = 200;
    streamState.Usage.CumulativeCountIn = 1;
    streamState.ConnectionStates.at(connectionId).FreshOffer = true;
    TInputBuffer::RecalculateStreamLimits(streamState);
    EXPECT_EQ(0, streamState.ConnectionStates.at(connectionId).InflatedByteLimit);
}

TEST(TInputBufferRecalculateStreamLimitsTest, InflatedByteLimit)
{
    auto connectionId1 = TGuid::Create();
    auto connectionId2 = TGuid::Create();
    TStreamState streamState = {
        .ConnectionStates = {
            {
                connectionId1,
                TConnectionState{
                    .UpdateEpoch = 0,
                    .Offer = {{TSystemTimestamp(10), 800}, {TSystemTimestamp(9), 400}, {TSystemTimestamp(6), 200}, {TSystemTimestamp(5), 100}},
                    .FreshOffer = true,
                },
            },
            {
                connectionId2,
                TConnectionState{
                    .UpdateEpoch = 0,
                    .Offer = {{TSystemTimestamp(12), 100}, {TSystemTimestamp(5), 200}},
                    .FreshOffer = true,
                },
            },
        },
        .RecalculateCounter = 0,
        .LimitUsageState = MakeLimitState(1000),
    };
    TInputBuffer::RecalculateStreamLimits(streamState);
    EXPECT_EQ(700, streamState.ConnectionStates.at(connectionId1).InflatedByteLimit);
    EXPECT_EQ(200, streamState.ConnectionStates.at(connectionId2).InflatedByteLimit);
}

TEST(TInputBufferRecalculateStreamLimitsTest, Cleanup)
{
    auto connectionId1 = TGuid::Create();
    auto connectionId2 = TGuid::Create();
    TStreamState streamState = {
        .ConnectionStates = {
            {
                connectionId1,
                TConnectionState{
                    .UpdateEpoch = 100,
                    .Offer = {{TSystemTimestamp(10), 800}, {TSystemTimestamp(9), 400}, {TSystemTimestamp(6), 200}, {TSystemTimestamp(5), 100}},
                    .FreshOffer = true,
                    .InflatedByteLimit = 100500,
                },
            },
            {
                connectionId2,
                TConnectionState{
                    .UpdateEpoch = 0,
                    .Offer = {{TSystemTimestamp(12), 100}, {TSystemTimestamp(5), 200}},
                    .FreshOffer = true,
                    .InflatedByteLimit = 100500,
                },
            },
        },
        .RecalculateCounter = 0,
        .Epoch = 101,
        .LimitUsageState = MakeLimitState(0),
    };
    TInputBuffer::RecalculateStreamLimits(streamState);
    EXPECT_FALSE(streamState.ConnectionStates.contains(connectionId2));
    ASSERT_TRUE(streamState.ConnectionStates.contains(connectionId1));
    EXPECT_EQ(0, streamState.ConnectionStates.at(connectionId1).InflatedByteLimit);
}

TEST(TInputBufferRecalculateStreamLimitsTest, RegrantKeepsStaleConnections)
{
    auto staleConnectionId = TGuid::Create();
    auto freshConnectionId = TGuid::Create();
    TStreamState streamState = {
        .ConnectionStates = {
            {
                staleConnectionId,
                TConnectionState{
                    .UpdateEpoch = 0,
                    .Offer = {{TSystemTimestamp(12), 100}, {TSystemTimestamp(5), 200}},
                    .InflatedByteLimit = 100500,
                },
            },
            {
                freshConnectionId,
                TConnectionState{
                    .UpdateEpoch = 100,
                    .Offer = {{TSystemTimestamp(10), 800}, {TSystemTimestamp(9), 400}},
                },
            },
        },
        .RecalculateCounter = 42,
        .Epoch = 101,
        .LimitUsageState = MakeLimitState(1000),
    };
    TInputBuffer::RecalculateStreamLimits(streamState, /*collectStaleConnections*/ false);
    ASSERT_TRUE(streamState.ConnectionStates.contains(staleConnectionId));
    EXPECT_EQ(200, streamState.ConnectionStates.at(staleConnectionId).InflatedByteLimit);
    EXPECT_EQ(400, streamState.ConnectionStates.at(freshConnectionId).InflatedByteLimit);
    EXPECT_EQ(101, streamState.Epoch);
    EXPECT_EQ(42, streamState.RecalculateCounter);
}

TEST(TInputBufferGetPendingSizeTest, Simple)
{
    auto connectionId1 = TGuid::Create();
    auto connectionId2 = TGuid::Create();
    const TStreamState streamState = {
        .ConnectionStates = {
            {
                connectionId1,
                TConnectionState{
                    .Offer = {{TSystemTimestamp(10), 800}, {TSystemTimestamp(9), 400}},
                },
            },
            {
                connectionId2,
                TConnectionState{
                    .Offer = {{TSystemTimestamp(12), 100}, {TSystemTimestamp(5), 200}},
                },
            },
        },
    };

    EXPECT_EQ(TInputBuffer::GetPendingSize(streamState), 1500);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TInputBufferMessagesPriorityQueueTest, ExtractionOrder)
{
    TInputBuffer::TMessagesPriorityQueue queue;
    std::vector<std::pair<ui64, ui64>> keys = {{2, 4}, {1, 1}, {1, 5}, {3, 0}, {1, 3}, {2, 2}};
    for (auto [timestamp, seqNo] : keys) {
        queue.push({.AlignmentTimestamp = TSystemTimestamp(timestamp), .SeqNo = seqNo});
    }
    EXPECT_EQ(queue.size(), keys.size());

    std::sort(keys.begin(), keys.end());
    for (auto [timestamp, seqNo] : keys) {
        EXPECT_EQ(queue.front().SeqNo, seqNo);
        auto extracted = queue.extract_front();
        EXPECT_EQ(extracted.AlignmentTimestamp, TSystemTimestamp(timestamp));
        EXPECT_EQ(extracted.SeqNo, seqNo);
    }
    EXPECT_TRUE(queue.empty());
}

TEST(TInputBufferMessagesPriorityQueueTest, LargeRandomRoundTrip)
{
    TFastRng64 rng(42);
    TInputBuffer::TMessagesPriorityQueue queue;
    std::vector<std::pair<ui64, ui64>> keys;
    keys.reserve(5000);
    for (ui64 seqNo = 0; seqNo < 5000; ++seqNo) {
        keys.emplace_back(rng.GenRand() % 16, seqNo);
        queue.push({.AlignmentTimestamp = TSystemTimestamp(keys.back().first), .SeqNo = keys.back().second});
    }

    std::sort(keys.begin(), keys.end());
    for (auto [timestamp, seqNo] : keys) {
        auto extracted = queue.extract_front();
        ASSERT_EQ(extracted.AlignmentTimestamp, TSystemTimestamp(timestamp));
        ASSERT_EQ(extracted.SeqNo, seqNo);
    }
    EXPECT_TRUE(queue.empty());
}

TEST(TInputBufferOfferedRateTest, EstimatesProducerRateFromBacklogSpan)
{
    TStreamState streamState;
    streamState.LimitUsageState = New<TStreamLimitUsageState>(/*inflation*/ 0);

    // Two connections announce backlog: 30 MB produced over the event-time span
    // between the oldest (990) and newest (998) order timestamps = 8 seconds.
    auto& first = streamState.ConnectionStates[TGuid::Create()];
    first.Offer = {{TSystemTimestamp(995), 10'000'000}, {TSystemTimestamp(990), 10'000'000}};
    auto& second = streamState.ConnectionStates[TGuid::Create()];
    second.Offer = {{TSystemTimestamp(998), 10'000'000}};

    TInputBuffer::RecalculateStreamLimits(streamState, /*collectStaleConnections*/ true);
    EXPECT_DOUBLE_EQ(streamState.LimitUsageState->GetOfferedInflatedBytesPerSecond(), 30'000'000.0 / 8);

    // Empty backlog: no estimate.
    for (auto& [connectionId, connectionState] : streamState.ConnectionStates) {
        connectionState.Offer.clear();
    }
    TInputBuffer::RecalculateStreamLimits(streamState, /*collectStaleConnections*/ true);
    EXPECT_DOUBLE_EQ(streamState.LimitUsageState->GetOfferedInflatedBytesPerSecond(), 0.0);
}

TEST(TInputBufferOfferedRateTest, SingleTimestampBacklogIsCappedByAcceptedHistory)
{
    TStreamState streamState;
    streamState.LimitUsageState = New<TStreamLimitUsageState>(/*inflation*/ 0);

    // A 500 MB backlog announced within a single timestamp: with no history the
    // cold-start estimate claims the whole backlog per second.
    auto& connection = streamState.ConnectionStates[TGuid::Create()];
    connection.Offer = {{TSystemTimestamp(1000), 500'000'000}};
    TInputBuffer::RecalculateStreamLimits(streamState, /*collectStaleConnections*/ true);
    EXPECT_DOUBLE_EQ(streamState.LimitUsageState->GetOfferedInflatedBytesPerSecond(), 500'000'000.0);

    // With a steady 10 MB/s accepted history the same announcement is capped by
    // a multiple of the historical rate instead.
    for (i64 ts = 700; ts <= 1000; ++ts) {
        streamState.OfferedRateEstimator->RecordAccepted(10'000'000, ts);
    }
    TInputBuffer::RecalculateStreamLimits(streamState, /*collectStaleConnections*/ true);
    const double capped = streamState.LimitUsageState->GetOfferedInflatedBytesPerSecond();
    EXPECT_GE(capped, 10'000'000.0);
    EXPECT_LE(capped, 100'000'000.0);
}

TEST(TInputBufferOfferedRateTest, DiagnosticsAreCollectedOnlyWhenEnabled)
{
    TStreamState streamState;
    streamState.LimitUsageState = MakeLimitState(1000);
    streamState.ConnectionStates[TGuid::Create()].Offer = {{TSystemTimestamp(990), 200}};

    TInputBuffer::RecalculateStreamLimits(streamState, /*collectStaleConnections*/ true);
    EXPECT_FALSE(streamState.LimitUsageState->ReadInputBufferDiagnostics());

    streamState.LimitUsageState->SetDiagnosticsEnabled(true);
    TInputBuffer::RecalculateStreamLimits(streamState, /*collectStaleConnections*/ true);
    EXPECT_TRUE(streamState.LimitUsageState->ReadInputBufferDiagnostics());

    streamState.LimitUsageState->SetDiagnosticsEnabled(false);
    EXPECT_FALSE(streamState.LimitUsageState->ReadInputBufferDiagnostics());
    TInputBuffer::RecalculateStreamLimits(streamState, /*collectStaleConnections*/ true);
    EXPECT_FALSE(streamState.LimitUsageState->ReadInputBufferDiagnostics());
}

// Drives the REAL drain-cycle sampling path (add → extract → inter-extraction
// interval) with an injected clock, instead of feeding RecordCycle by hand.
TEST(TInputBufferEpochCycleTest, SamplesInterExtractionIntervals)
{
    const TStreamId streamId("input");
    auto computationSpec = New<TComputationSpec>();
    computationSpec->InputStreamIds.insert(streamId);
    auto dynamicSpec = New<TDynamicComputationSpec>();
    dynamicSpec->BatchDuration = TDuration::Zero();
    auto tracker = New<TEpochCycleTracker>();
    auto now = std::make_shared<TInstant>(TInstant::Seconds(1000));

    auto buffer = New<TInputBuffer>(
        TJobId(TGuid::Create()),
        NFlow::TStreamLimitUsageStateMap{{streamId, New<TStreamLimitUsageState>(/*inflationPerMessage*/ 0)}},
        tracker,
        THashMap<TStreamId, NFlow::TOfferedRateEstimatorPtr>{},
        computationSpec,
        TComputationId("computation"),
        dynamicSpec,
        GetSyncInvoker(),
        NProfiling::TProfiler{},
        [now] {
            return *now;
        });
    buffer->UpdateMessageTransferingInfo(New<TMessageTransferingInfo>());

    auto connectionId = TGuid::Create();
    auto schema = New<NTableClient::TTableSchema>();
    int sequence = 0;
    auto extractOne = [&] {
        ++sequence;
        TMessageBuilder builder(streamId, schema);
        builder.SetMessageId(TMessageId(Format("msg-%v", sequence)));
        builder.SetSystemTimestamp(TSystemTimestamp(100 + sequence));
        builder.SetAlignmentTimestamp(TSystemTimestamp(100 + sequence));
        builder.SetEventTimestamp(TSystemTimestamp(100 + sequence));
        auto message = New<TInputMessage>(builder.Finish(), MakeKey(ToString(sequence)));
        // The sync invoker completes both futures before the calls return.
        Y_UNUSED(buffer->AddMessages(connectionId, {std::move(message)}, /*onProcessed*/ {}));
        auto batchOrError = buffer->GetInputBatch({streamId}).TryGet();
        ASSERT_TRUE(batchOrError.has_value());
        EXPECT_EQ(std::ssize(batchOrError->ValueOrThrow()), 1);
    };

    extractOne();
    for (int i = 0; i < 4; ++i) {
        *now += TDuration::Seconds(5);
        extractOne();
    }

    auto medianCycle = tracker->GetMedianCycle();
    ASSERT_TRUE(medianCycle.has_value());
    EXPECT_EQ(*medianCycle, TDuration::Seconds(5));
}

TEST(TInputBufferTimestampTest, UsesFrontMessageUntilTransferStatisticsArrive)
{
    const TStreamId streamId("input");
    auto computationSpec = New<TComputationSpec>();
    computationSpec->InputStreamIds.insert(streamId);
    computationSpec->InputOrdering->TimeType = ETimeType::EventTime;
    auto dynamicSpec = New<TDynamicComputationSpec>();
    dynamicSpec->BatchDuration = TDuration::Zero();

    auto buffer = New<TInputBuffer>(
        TJobId(TGuid::Create()),
        NFlow::TStreamLimitUsageStateMap{{streamId, MakeLimitState(1'000'000)}},
        /*epochCycleTracker*/ nullptr,
        THashMap<TStreamId, NFlow::TOfferedRateEstimatorPtr>{},
        computationSpec,
        TComputationId("computation"),
        dynamicSpec,
        GetSyncInvoker(),
        NProfiling::TProfiler{},
        [] {
            return TInstant::Seconds(1000);
        });

    TMessageBuilder builder(streamId, New<NTableClient::TTableSchema>());
    builder.SetMessageId(TMessageId("msg"));
    builder.SetSystemTimestamp(TSystemTimestamp(150));
    builder.SetAlignmentTimestamp(TSystemTimestamp(150));
    builder.SetEventTimestamp(TSystemTimestamp(120));
    auto message = New<TInputMessage>(builder.Finish(), MakeKey("key"));
    NConcurrency::WaitFor(buffer->AddMessages(TGuid::Create(), {std::move(message)}, /*onProcessed*/ {}))
        .ThrowOnError();
    EXPECT_EQ(buffer->GetMinOrderingKey(), MakeOrderingKey(TSystemTimestamp(120), TSystemTimestamp(120), /*params*/ {}, /*staleBound*/ ZeroSystemTimestamp));

    auto transferInfo = New<TMessageTransferingInfo>();
    transferInfo->StreamTimestampStatistics[streamId].RegisterMessage(TTimestampStatisticsRegistrationInfo(30));
    buffer->UpdateMessageTransferingInfo(transferInfo);
    EXPECT_EQ(buffer->GetMinOrderingKey(), MakeOrderingKey(TSystemTimestamp(180), TSystemTimestamp(180), /*params*/ {}, /*staleBound*/ ZeroSystemTimestamp));
}

////////////////////////////////////////////////////////////////////////////////

class TInputBufferStreamPriorityTest
    : public ::testing::Test
{
protected:
    const TStreamId Urgent = TStreamId("urgent");
    const TStreamId Backfill = TStreamId("backfill");

    // With this clock the default two-hour boost age saturates, so nothing is stale by default.
    const std::shared_ptr<TInstant> Now_ = std::make_shared<TInstant>(TInstant::Seconds(1000));

    TIntrusivePtr<TInputBuffer> Buffer_;

    void CreateBuffer(
        THashMap<TStreamId, int> priorities,
        i64 maxRowsPerBatch = 1000,
        std::optional<TDuration> staleInputBoostAge = {},
        IInvokerPtr invoker = GetSyncInvoker())
    {
        auto computationSpec = New<TComputationSpec>();
        computationSpec->InputStreamIds = {Urgent, Backfill};
        computationSpec->InputOrdering->StreamPriorities = std::move(priorities);
        auto dynamicSpec = MakeDynamicSpec(maxRowsPerBatch, staleInputBoostAge);

        Buffer_ = New<TInputBuffer>(
            TJobId(TGuid::Create()),
            NFlow::TStreamLimitUsageStateMap{
                {Urgent, MakeLimitState(1'000'000)},
                {Backfill, MakeLimitState(1'000'000)},
            },
            /*epochCycleTracker*/ nullptr,
            THashMap<TStreamId, NFlow::TOfferedRateEstimatorPtr>{},
            computationSpec,
            TComputationId("computation"),
            dynamicSpec,
            std::move(invoker),
            NProfiling::TProfiler{},
            [now = Now_] {
                return *now;
            });
    }

    void AddMessage(
        const TStreamId& streamId,
        TStringBuf messageId,
        TSystemTimestamp alignmentTimestamp,
        TSystemTimestamp eventTimestamp,
        std::optional<TSystemTimestamp> systemTimestamp = {})
    {
        TMessageBuilder builder(streamId, New<NTableClient::TTableSchema>());
        builder.SetMessageId(TMessageId(messageId));
        builder.SetSystemTimestamp(systemTimestamp.value_or(alignmentTimestamp));
        builder.SetAlignmentTimestamp(alignmentTimestamp);
        builder.SetEventTimestamp(eventTimestamp);
        auto message = New<TInputMessage>(builder.Finish(), MakeKey(std::string(messageId)));
        NConcurrency::WaitFor(Buffer_->AddMessages(TGuid::Create(), {std::move(message)}, /*onProcessed*/ {}))
            .ThrowOnError();
    }

    std::vector<std::string> ExtractBatch(const THashSet<TStreamId>& allowedStreams)
    {
        auto batch = NConcurrency::WaitFor(Buffer_->GetInputBatch(allowedStreams))
            .ValueOrThrow();
        std::vector<std::string> messageIds;
        for (const auto& message : batch) {
            messageIds.emplace_back(message->MessageId.Underlying());
        }
        return messageIds;
    }

    // The backfill carries old event timestamps, so its stabilized timestamp is far below the urgent one.
    void AddWidestGapMessages()
    {
        AddMessage(Urgent, "u1", MaxAdequateTimestamp, MaxAdequateTimestamp);
        AddMessage(Backfill, "b1", MaxAdequateTimestamp, TSystemTimestamp(1));
        AddMessage(Urgent, "u2", MaxAdequateTimestamp, MaxAdequateTimestamp);
        AddMessage(Backfill, "b2", MaxAdequateTimestamp, TSystemTimestamp(1));
    }

    static TDynamicComputationSpecPtr MakeDynamicSpec(i64 maxRowsPerBatch, std::optional<TDuration> staleInputBoostAge)
    {
        auto dynamicSpec = New<TDynamicComputationSpec>();
        dynamicSpec->BatchDuration = TDuration::Zero();
        dynamicSpec->MaxRowsPerBatch = NYTree::TSize(maxRowsPerBatch);
        if (staleInputBoostAge) {
            dynamicSpec->StaleInputBoostAge = *staleInputBoostAge;
        }
        return dynamicSpec;
    }
};

TEST_F(TInputBufferStreamPriorityTest, ReconfigureReturnsQueuedMessagesWithNewLimits)
{
    CreateBuffer(/*priorities*/ {});
    auto spec = MakeDynamicSpec(/*maxRowsPerBatch*/ 1000, /*staleInputBoostAge*/ {});
    spec->BatchDuration = TDuration::Minutes(5);
    Buffer_->Reconfigure(spec, /*allInputsDrained*/ false);
    EXPECT_TRUE(ExtractBatch({Urgent, Backfill}).empty());

    auto futureBatch = Buffer_->GetInputBatch({Urgent});
    AddWidestGapMessages();
    EXPECT_FALSE(futureBatch.IsSet());

    auto updated = MakeDynamicSpec(/*maxRowsPerBatch*/ 1, /*staleInputBoostAge*/ {});
    updated->BatchDuration = spec->BatchDuration;
    Buffer_->Reconfigure(updated, /*allInputsDrained*/ false);
    auto batch = NConcurrency::WaitFor(futureBatch.WithTimeout(TDuration::Seconds(5)))
        .ValueOrThrow();
    ASSERT_EQ(1u, batch.size());
    EXPECT_EQ(TMessageId("u1"), batch.front()->MessageId);

    // A full batch leaves no delay for the remaining backlog.
    auto next = NConcurrency::WaitFor(Buffer_->GetInputBatch({Urgent}).WithTimeout(TDuration::Seconds(5)))
        .ValueOrThrow();
    ASSERT_EQ(1u, next.size());
    EXPECT_EQ(TMessageId("u2"), next.front()->MessageId);
    EXPECT_THAT(ExtractBatch({Backfill}), ::testing::ElementsAre("b1"));
}

TEST_F(TInputBufferStreamPriorityTest, DrainedPeriodOnlyCapsTheDelayWhileDraining)
{
    auto queue = New<NConcurrency::TActionQueue>("InputBatch");
    CreateBuffer(/*priorities*/ {}, /*maxRowsPerBatch*/ 1000, /*staleInputBoostAge*/ {}, queue->GetInvoker());
    auto spec = MakeDynamicSpec(/*maxRowsPerBatch*/ 1000, /*staleInputBoostAge*/ {});
    spec->BatchDuration = TDuration::Minutes(5);
    spec->DrainedBatchPeriod = TDuration::MilliSeconds(20);
    Buffer_->Reconfigure(spec, /*allInputsDrained*/ true);
    EXPECT_TRUE(ExtractBatch({Urgent}).empty());
    auto futureBatch = Buffer_->GetInputBatch({Urgent});
    AddMessage(
        Urgent,
        "u1",
        /*alignmentTimestamp*/ TSystemTimestamp(1),
        /*eventTimestamp*/ TSystemTimestamp(1));
    NConcurrency::WaitFor(NConcurrency::TDelayedExecutor::MakeDelayed(TDuration::MilliSeconds(100)))
        .ThrowOnError();
    EXPECT_FALSE(futureBatch.IsSet());

    auto draining = NYTree::CloneYsonStruct(spec);
    draining->Draining = true;
    Buffer_->Reconfigure(draining, /*allInputsDrained*/ true);
    auto batch = NConcurrency::WaitFor(futureBatch.WithTimeout(TDuration::Seconds(5)))
        .ValueOrThrow();
    ASSERT_EQ(1u, batch.size());
    EXPECT_EQ(TMessageId("u1"), batch.front()->MessageId);
    auto next = NConcurrency::WaitFor(Buffer_->GetInputBatch({Urgent}).WithTimeout(TDuration::Seconds(5)))
        .ValueOrThrow();
    EXPECT_TRUE(next.empty());

    auto immediate = MakeDynamicSpec(/*maxRowsPerBatch*/ 1000, /*staleInputBoostAge*/ {});
    immediate->Draining = true;
    immediate->DrainedBatchPeriod = TDuration::Minutes(5);
    Buffer_->Reconfigure(immediate, /*allInputsDrained*/ true);
    EXPECT_TRUE(ExtractBatch({Urgent}).empty());
    auto last = NConcurrency::WaitFor(Buffer_->GetInputBatch({Urgent}).WithTimeout(TDuration::Seconds(5)))
        .ValueOrThrow();
    EXPECT_TRUE(last.empty());
}

TEST_F(TInputBufferStreamPriorityTest, DemotedStreamOnlyTopsUpBatches)
{
    CreateBuffer({{Backfill, -1}}, /*maxRowsPerBatch*/ 3);
    AddWidestGapMessages();
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("u1", "u2", "b1"));
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("b2"));
}

TEST_F(TInputBufferStreamPriorityTest, DefaultPrioritiesKeepTimestampOrder)
{
    CreateBuffer({}, /*maxRowsPerBatch*/ 3);
    AddWidestGapMessages();
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("b1", "b2", "u1"));
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("u2"));
}

TEST_F(TInputBufferStreamPriorityTest, ExtremePriorities)
{
    for (auto [urgentPriority, backfillPriority] : {std::pair(15, 14), std::pair(-14, -15)}) {
        CreateBuffer({{Urgent, urgentPriority}, {Backfill, backfillPriority}});
        AddMessage(Urgent, "u1", MaxAdequateTimestamp, MaxAdequateTimestamp);
        AddMessage(Backfill, "b1", TSystemTimestamp(1), TSystemTimestamp(1));
        EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("u1", "b1"))
            << urgentPriority << " vs " << backfillPriority;
    }
}

TEST_F(TInputBufferStreamPriorityTest, NegativeStabilizedTimestampStaysInItsClass)
{
    CreateBuffer({{Backfill, -1}});
    auto transferInfo = New<TMessageTransferingInfo>();
    transferInfo->StreamTimestampStatistics[Urgent].RegisterMessage(TTimestampStatisticsRegistrationInfo(-1000));
    Buffer_->UpdateMessageTransferingInfo(transferInfo);

    AddMessage(Backfill, "b1", TSystemTimestamp(1), TSystemTimestamp(1));
    AddMessage(Urgent, "u1", TSystemTimestamp(100), TSystemTimestamp(100));
    EXPECT_EQ(Buffer_->GetMinOrderingKey(), MakeOrderingKey(TSystemTimestamp(0), TSystemTimestamp(0), /*params*/ {}, /*staleBound*/ ZeroSystemTimestamp));
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("u1", "b1"));
}

TEST_F(TInputBufferStreamPriorityTest, ThrottlerKeyCarriesPriority)
{
    CreateBuffer({{Backfill, -1}});
    AddMessage(Urgent, "u1", TSystemTimestamp(500), TSystemTimestamp(500));
    AddMessage(Backfill, "b1", TSystemTimestamp(500), TSystemTimestamp(10));
    EXPECT_EQ(Buffer_->GetMinOrderingKey(), MakeOrderingKey(TSystemTimestamp(500), TSystemTimestamp(500), /*params*/ {}, /*staleBound*/ ZeroSystemTimestamp));

    EXPECT_THAT(ExtractBatch({Urgent}), ::testing::ElementsAre("u1"));
    EXPECT_EQ(Buffer_->GetMinOrderingKey(), MakeOrderingKey(TSystemTimestamp(10), TSystemTimestamp(10), {.Priority = -1}, /*staleBound*/ ZeroSystemTimestamp));
}

////////////////////////////////////////////////////////////////////////////////

class TInputBufferStaleInputBoostTest
    : public TInputBufferStreamPriorityTest
{
protected:
    static constexpr auto BoostAge = TDuration::Seconds(1'000);

    TInputBufferStaleInputBoostTest()
    {
        *Now_ = TInstant::Seconds(100'000);
    }

    TSystemTimestamp ComputeTimestampSecondsAgo(ui64 seconds) const
    {
        return TSystemTimestamp(Now_->Seconds() - seconds);
    }

    // The system and alignment timestamps of these messages are equal.
    void AddMessage(const TStreamId& streamId, TStringBuf messageId, TSystemTimestamp timestamp)
    {
        TInputBufferStreamPriorityTest::AddMessage(streamId, messageId, timestamp, timestamp);
    }

    bool IsThrottlerKeyStale()
    {
        // Every stale key is below the smallest fresh key.
        return Buffer_->GetMinOrderingKey() < MakeOrderingKey(ZeroSystemTimestamp, ZeroSystemTimestamp, {.Priority = MaxStreamPriority}, /*staleBound*/ ZeroSystemTimestamp);
    }
};

TEST_F(TInputBufferStaleInputBoostTest, ThresholdBoundary)
{
    CreateBuffer({{Backfill, -1}}, /*maxRowsPerBatch*/ 1000, BoostAge);
    AddMessage(Backfill, "b1", ComputeTimestampSecondsAgo(BoostAge.Seconds()));
    AddMessage(Urgent, "u1", ComputeTimestampSecondsAgo(10));
    EXPECT_FALSE(IsThrottlerKeyStale());
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("u1", "b1"));

    AddMessage(Backfill, "b2", ComputeTimestampSecondsAgo(BoostAge.Seconds() + 1));
    AddMessage(Urgent, "u2", ComputeTimestampSecondsAgo(10));
    EXPECT_TRUE(IsThrottlerKeyStale());
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("b2", "u2"));
}

TEST_F(TInputBufferStaleInputBoostTest, StalenessUsesSystemTimestamp)
{
    CreateBuffer({{Backfill, -1}}, /*maxRowsPerBatch*/ 1000, BoostAge);
    const auto cutoff = BoostAge.Seconds();
    // A merged Swift output may inherit an old alignment timestamp and a fresh system timestamp.
    auto backfillAlignment = ComputeTimestampSecondsAgo(cutoff + 100);
    TInputBufferStreamPriorityTest::AddMessage(Backfill, "b1", backfillAlignment, backfillAlignment, ComputeTimestampSecondsAgo(cutoff - 100));
    AddMessage(Urgent, "u1", ComputeTimestampSecondsAgo(cutoff - 90));
    EXPECT_FALSE(IsThrottlerKeyStale());
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("u1", "b1"));
}

TEST_F(TInputBufferStaleInputBoostTest, StaleBeatsPriority)
{
    CreateBuffer({{Urgent, MaxStreamPriority}, {Backfill, -1}}, /*maxRowsPerBatch*/ 1000, BoostAge);
    AddMessage(Urgent, "u1", ComputeTimestampSecondsAgo(10));
    AddMessage(Backfill, "b1", ComputeTimestampSecondsAgo(2 * BoostAge.Seconds()));
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("b1", "u1"));
}

TEST_F(TInputBufferStaleInputBoostTest, PriorityAppliesAmongStaleMessages)
{
    CreateBuffer({{Backfill, -1}}, /*maxRowsPerBatch*/ 1000, BoostAge);
    AddMessage(Urgent, "u1", ComputeTimestampSecondsAgo(2 * BoostAge.Seconds()));
    AddMessage(Backfill, "b1", ComputeTimestampSecondsAgo(3 * BoostAge.Seconds()));
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("u1", "b1"));
}

TEST_F(TInputBufferStaleInputBoostTest, StarvedDemotedStreamDrains)
{
    CreateBuffer({{Backfill, -1}}, /*maxRowsPerBatch*/ 1, BoostAge);
    AddMessage(Backfill, "b1", ComputeTimestampSecondsAgo(0));
    AddMessage(Urgent, "u1", ComputeTimestampSecondsAgo(0));
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("u1"));

    *Now_ += BoostAge + TDuration::Seconds(1);
    AddMessage(Backfill, "b2", ComputeTimestampSecondsAgo(0));
    AddMessage(Urgent, "u2", ComputeTimestampSecondsAgo(0));
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("b1"));
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("u2"));
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("b2"));
}

TEST_F(TInputBufferStaleInputBoostTest, ZeroAgeDisablesBoost)
{
    CreateBuffer({{Backfill, -1}}, /*maxRowsPerBatch*/ 1000, TDuration::Zero());
    AddMessage(Urgent, "u1", ComputeTimestampSecondsAgo(10));
    AddMessage(Backfill, "b1", ComputeTimestampSecondsAgo(2 * BoostAge.Seconds()));
    EXPECT_FALSE(IsThrottlerKeyStale());
    EXPECT_THAT(ExtractBatch({Urgent, Backfill}), ::testing::ElementsAre("u1", "b1"));
}

TEST_F(TInputBufferStaleInputBoostTest, ReconfigureChangesBoostAge)
{
    CreateBuffer({{Backfill, -1}}, /*maxRowsPerBatch*/ 1000, BoostAge);
    AddMessage(Backfill, "b1", ComputeTimestampSecondsAgo(2 * BoostAge.Seconds()));
    EXPECT_TRUE(IsThrottlerKeyStale());

    Buffer_->Reconfigure(MakeDynamicSpec(/*maxRowsPerBatch*/ 1000, TDuration::Zero()), /*allInputsDrained*/ false);
    EXPECT_FALSE(IsThrottlerKeyStale());

    Buffer_->Reconfigure(MakeDynamicSpec(/*maxRowsPerBatch*/ 1000, BoostAge), /*allInputsDrained*/ false);
    EXPECT_TRUE(IsThrottlerKeyStale());
}

TEST(TInputBufferInflightMetricsTest, ExcludesExtractedAndDeduplicatedMessages)
{
    const TStreamId streamId("input");
    const TStreamId otherStreamId("other");
    auto computationSpec = New<TComputationSpec>();
    computationSpec->InputStreamIds = {streamId, otherStreamId};
    auto dynamicSpec = New<TDynamicComputationSpec>();
    dynamicSpec->BatchDuration = TDuration::Zero();
    auto now = std::make_shared<TInstant>(TInstant::Seconds(1000));

    auto buffer = New<TInputBuffer>(
        TJobId(TGuid::Create()),
        NFlow::TStreamLimitUsageStateMap{
            {streamId, New<TStreamLimitUsageState>(/*inflationPerMessage*/ 0)},
            {otherStreamId, New<TStreamLimitUsageState>(/*inflationPerMessage*/ 0)},
        },
        /*epochCycleTracker*/ nullptr,
        THashMap<TStreamId, NFlow::TOfferedRateEstimatorPtr>{},
        computationSpec,
        TComputationId("computation"),
        dynamicSpec,
        GetSyncInvoker(),
        NProfiling::TProfiler{},
        [now] {
            return *now;
        });
    buffer->UpdateMessageTransferingInfo(New<TMessageTransferingInfo>());

    const auto connectionId = TGuid::Create();
    for (const auto& inputStreamId : {streamId, otherStreamId}) {
        buffer->AddConnectionOffer(connectionId, {{inputStreamId, {
                        {TSystemTimestamp(1020), 1'000},
                        {TSystemTimestamp(1010), 1'000},
                                                                  }}});
    }

    auto schema = New<NTableClient::TTableSchema>();
    auto acknowledged = std::make_shared<THashSet<TMessageId>>();
    auto addMessage = [&] (int index, TStreamId inputStreamId) {
        TMessageBuilder builder(inputStreamId, schema);
        auto messageId = TMessageId(Format("msg-%v", index));
        builder.SetMessageId(messageId);
        builder.SetSystemTimestamp(TSystemTimestamp(100 + index));
        builder.SetAlignmentTimestamp(TSystemTimestamp(100 + index));
        builder.SetEventTimestamp(TSystemTimestamp(100 + index));
        auto message = New<TInputMessage>(builder.Finish(), MakeKey(ToString(index)));
        auto onProcessed = BIND([acknowledged] (TJobId, std::vector<TMessageId> messageIds) {
            acknowledged->insert(messageIds.begin(), messageIds.end());
        });
        NConcurrency::WaitFor(buffer->AddMessages(connectionId, {std::move(message)}, std::move(onProcessed)))
            .ThrowOnError();
        return messageId;
    };

    auto firstId = addMessage(1, streamId);
    auto metrics = NConcurrency::WaitFor(buffer->GetInflightMetrics()).ValueOrThrow().at(streamId);
    EXPECT_EQ(metrics->Count, 1);
    ASSERT_TRUE(metrics->ByteSize);
    EXPECT_GT(*metrics->ByteSize, 0);
    ASSERT_EQ(metrics->ReadyCount, 1);
    EXPECT_FALSE(metrics->OfferedCountPerSec);
    EXPECT_FALSE(metrics->ProcessedCountPerSec);

    NConcurrency::WaitFor(buffer->GetInputBatch({streamId})).ThrowOnError();
    metrics = NConcurrency::WaitFor(buffer->GetInflightMetrics()).ValueOrThrow().at(streamId);
    EXPECT_EQ(metrics->Count, 1);
    ASSERT_EQ(metrics->ReadyCount, 0);

    buffer->MarkDeduplicated({firstId});

    metrics = NConcurrency::WaitFor(buffer->GetInflightMetrics()).ValueOrThrow().at(streamId);
    EXPECT_EQ(metrics->Count, 0);
    EXPECT_EQ(metrics->ByteSize, 0);
    ASSERT_EQ(metrics->ReadyCount, 0);
    EXPECT_FALSE(metrics->ProcessedCountPerSec);
    EXPECT_TRUE(acknowledged->contains(firstId));

    auto secondId = addMessage(2, streamId);
    auto thirdId = addMessage(3, streamId);
    auto otherId = addMessage(4, otherStreamId);
    auto otherMetrics = NConcurrency::WaitFor(buffer->GetInflightMetrics()).ValueOrThrow().at(otherStreamId);
    ASSERT_TRUE(otherMetrics->ByteSize);
    const auto otherPersistedBytes = *otherMetrics->ByteSize;
    metrics = NConcurrency::WaitFor(buffer->GetInflightMetrics()).ValueOrThrow().at(streamId);
    ASSERT_TRUE(metrics->ByteSize);
    const auto persistedBytes = *metrics->ByteSize;
    NConcurrency::WaitFor(buffer->GetInputBatch({streamId, otherStreamId})).ThrowOnError();
    *now += TDuration::Minutes(5);
    buffer->MarkPersisted({secondId, otherId, thirdId});

    metrics = NConcurrency::WaitFor(buffer->GetInflightMetrics()).ValueOrThrow().at(streamId);
    EXPECT_EQ(metrics->Count, 0);
    EXPECT_EQ(metrics->ByteSize, 0);
    ASSERT_EQ(metrics->ReadyCount, 0);
    ASSERT_TRUE(metrics->ProcessedCountPerSec);
    EXPECT_NEAR(*metrics->ProcessedCountPerSec, 2.0 / 300, 1e-10);
    ASSERT_TRUE(metrics->ProcessedBytesPerSec);
    const auto expectedByteRate = persistedBytes / 300.0;
    EXPECT_NEAR(*metrics->ProcessedBytesPerSec, expectedByteRate, expectedByteRate * 1e-8);
    EXPECT_TRUE(acknowledged->contains(secondId));
    EXPECT_TRUE(acknowledged->contains(thirdId));
    EXPECT_TRUE(acknowledged->contains(otherId));

    otherMetrics = NConcurrency::WaitFor(buffer->GetInflightMetrics()).ValueOrThrow().at(otherStreamId);
    EXPECT_EQ(otherMetrics->Count, 0);
    EXPECT_EQ(otherMetrics->ByteSize, 0);
    ASSERT_TRUE(otherMetrics->ProcessedCountPerSec);
    EXPECT_NEAR(*otherMetrics->ProcessedCountPerSec, 1.0 / 300, 1e-10);
    ASSERT_TRUE(otherMetrics->ProcessedBytesPerSec);
    const auto otherExpectedByteRate = otherPersistedBytes / 300.0;
    EXPECT_NEAR(*otherMetrics->ProcessedBytesPerSec, otherExpectedByteRate, otherExpectedByteRate * 1e-8);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NWorker
