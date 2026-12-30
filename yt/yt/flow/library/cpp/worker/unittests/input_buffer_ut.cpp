#include <yt/yt/flow/library/cpp/worker/connection_grants.h>
#include <yt/yt/flow/library/cpp/worker/input_buffer_detail.h>
#include <yt/yt/flow/library/cpp/worker/input_manager.h>
#include <yt/yt/flow/library/cpp/worker/message_service.h>

#include <yt/yt/flow/library/cpp/buffers/offered_rate_estimator.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/message_batch.h>
#include <yt/yt/flow/library/cpp/common/payload_converter.h>
#include <yt/yt/flow/library/cpp/common/persisted_state_control.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage_state.h>

#include <yt/yt/flow/library/cpp/common/worker/message_service_proxy.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service.h>

#include <yt/yt/core/test_framework/framework.h>

#include <util/random/fast.h>

namespace NYT::NFlow::NWorker {
namespace {

using ::testing::Contains;
using ::testing::ElementsAre;
using ::testing::Pair;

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
        .LimitUsageState = MakeLimitState(1000),
    };
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_EQ(0, streamState.Usage.PendingInflatedBytes);
}

TEST(TInputBufferRecalculateStreamLimitsTest, Trivial)
{
    auto connectionId = TGuid::Create();
    TStreamState streamState = {
        .ConnectionStates = {
            {
                connectionId,
                TConnectionState{
                    .Offer = {},
                    .FreshOffer = true,
                    .InflatedByteLimit = 0,
                },
            },
        },
        .LimitUsageState = MakeLimitState(1000),
    };
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_EQ(900, streamState.ConnectionStates.at(connectionId).InflatedByteLimit);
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
                        .Offer = {{TSystemTimestamp(6), 200}},
                        .FreshOffer = freshOffer,
                    },
                },
            },
            .LimitUsageState = MakeLimitState(100),
        };
        TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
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
                    .Offer = {{TSystemTimestamp(6), 200}},
                    .FreshOffer = true,
                },
            },
        },
        .LimitUsageState = MakeLimitState(1),
    };
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_EQ(200, streamState.ConnectionStates.at(connectionId).InflatedByteLimit);

    // A non-empty buffer grants no credit until it drains.
    streamState.Usage.CumulativeByteIn = 200;
    streamState.Usage.CumulativeCountIn = 1;
    streamState.ConnectionStates.at(connectionId).FreshOffer = true;
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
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
                    .Offer = {{TSystemTimestamp(10), 800}, {TSystemTimestamp(9), 400}, {TSystemTimestamp(6), 200}, {TSystemTimestamp(5), 100}},
                    .FreshOffer = true,
                },
            },
            {
                connectionId2,
                TConnectionState{
                    .Offer = {{TSystemTimestamp(12), 100}, {TSystemTimestamp(5), 200}},
                    .FreshOffer = true,
                },
            },
        },
        .LimitUsageState = MakeLimitState(1000),
    };
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_EQ(700, streamState.ConnectionStates.at(connectionId1).InflatedByteLimit);
    EXPECT_EQ(200, streamState.ConnectionStates.at(connectionId2).InflatedByteLimit);

    auto idle = TGuid::Create();
    streamState.ConnectionStates[idle] = {};
    streamState.LimitUsageState->SetLimitBytes(3000);
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_EQ(1800, GetOrCrash(streamState.ConnectionStates, connectionId1).InflatedByteLimit);
    EXPECT_EQ(600, GetOrCrash(streamState.ConnectionStates, connectionId2).InflatedByteLimit);
    EXPECT_EQ(300, GetOrCrash(streamState.ConnectionStates, idle).InflatedByteLimit);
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
                    .Offer = {{TSystemTimestamp(10), 800}, {TSystemTimestamp(9), 400}, {TSystemTimestamp(6), 200}, {TSystemTimestamp(5), 100}},
                    .FreshOffer = true,
                    .InflatedByteLimit = 100500,
                    .LastActivityTime = TInstant::Seconds(1),
                },
            },
            {
                connectionId2,
                TConnectionState{
                    .Offer = {{TSystemTimestamp(12), 100}, {TSystemTimestamp(5), 200}},
                    .FreshOffer = true,
                    .InflatedByteLimit = 100500,
                },
            },
        },
        .LimitUsageState = MakeLimitState(0),
    };
    streamState.LimitUsageState->SetDiagnosticsEnabled(true);
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Seconds(24), TDuration::Seconds(24));
    EXPECT_EQ(1800, streamState.Usage.PendingInflatedBytes);
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Seconds(24) + TDuration::MicroSeconds(1), TDuration::Seconds(24));

    // Expiring offers count towards demand, but only live connections compete for grants.
    auto diagnostics = streamState.LimitUsageState->ReadInputBufferDiagnostics();
    ASSERT_TRUE(diagnostics);
    EXPECT_EQ(1800, diagnostics->OfferedRateEstimate.PendingInflatedBytes);
    EXPECT_EQ(1, diagnostics->OfferingConnectionCount);
    EXPECT_EQ(1500, streamState.Usage.PendingInflatedBytes);
    EXPECT_DOUBLE_EQ(1800.0 / 7, streamState.LimitUsageState->GetOfferedInflatedBytesPerSecond());
    EXPECT_FALSE(streamState.ConnectionStates.contains(connectionId2));
    ASSERT_TRUE(streamState.ConnectionStates.contains(connectionId1));
    EXPECT_EQ(0, streamState.ConnectionStates.at(connectionId1).InflatedByteLimit);
}

TEST(TInputBufferRecalculateStreamLimitsTest, OnlyUnusedGrantsGiveCurrentOfferPriority)
{
    for (bool empty : {false, true}) {
        TStreamState streamState = {.LimitUsageState = MakeLimitState(1)};
        auto& expired = streamState.ConnectionStates[TGuid::Create()];
        expired.FreshOffer = true;
        expired.InflatedByteLimit = 200;
        if (!empty) {
            expired.Offer = {{TSystemTimestamp(1), 200}};
            expired.Acquire(100);
        }

        auto now = TInstant::Seconds(10) + TDuration::MicroSeconds(1);
        auto& first = streamState.ConnectionStates[TGuid::Create()];
        auto& current = streamState.ConnectionStates[TGuid::Create()];
        first.Offer = {{TSystemTimestamp(2), 100}};
        current.Offer = {{TSystemTimestamp(3), 100}};
        for (auto* connection : {&first, &current}) {
            connection->FreshOffer = true;
            connection->RecordActivity(now);
        }

        TInputBuffer::RecalculateStreamLimits(streamState, now, TDuration::Seconds(10), /*connectionIndex*/ nullptr, &current);
        EXPECT_EQ(100, first.InflatedByteLimit);
        EXPECT_EQ(0, current.InflatedByteLimit);
    }
}

TEST(TInputBufferRecalculateStreamLimitsTest, PendingSize)
{
    auto connectionId1 = TGuid::Create();
    auto connectionId2 = TGuid::Create();
    TStreamState streamState = {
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
        .LimitUsageState = MakeLimitState(1000),
    };

    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_EQ(1500, streamState.Usage.PendingInflatedBytes);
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

    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_DOUBLE_EQ(streamState.LimitUsageState->GetOfferedInflatedBytesPerSecond(), 30'000'000.0 / 8);

    // Empty backlog: no estimate.
    for (auto& [connectionId, connectionState] : streamState.ConnectionStates) {
        connectionState.Offer.clear();
    }
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_EQ(0, streamState.Usage.PendingInflatedBytes);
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
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_DOUBLE_EQ(streamState.LimitUsageState->GetOfferedInflatedBytesPerSecond(), 500'000'000.0);

    // With a steady 10 MB/s accepted history the same announcement is capped by
    // a multiple of the historical rate instead.
    for (i64 ts = 700; ts <= 1000; ++ts) {
        streamState.OfferedRateEstimator->RecordAccepted(10'000'000, ts);
    }
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    const double capped = streamState.LimitUsageState->GetOfferedInflatedBytesPerSecond();
    EXPECT_GE(capped, 10'000'000.0);
    EXPECT_LE(capped, 100'000'000.0);
}

TEST(TInputBufferOfferedRateTest, DiagnosticsAreCollectedOnlyWhenEnabled)
{
    TStreamState streamState;
    streamState.LimitUsageState = MakeLimitState(1000);
    streamState.ConnectionStates[TGuid::Create()].Offer = {{TSystemTimestamp(990), 200}};

    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_FALSE(streamState.LimitUsageState->ReadInputBufferDiagnostics());

    streamState.LimitUsageState->SetDiagnosticsEnabled(true);
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_TRUE(streamState.LimitUsageState->ReadInputBufferDiagnostics());

    streamState.LimitUsageState->SetDiagnosticsEnabled(false);
    EXPECT_FALSE(streamState.LimitUsageState->ReadInputBufferDiagnostics());
    TInputBuffer::RecalculateStreamLimits(streamState, TInstant::Zero(), TDuration::Max());
    EXPECT_FALSE(streamState.LimitUsageState->ReadInputBufferDiagnostics());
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
    NConcurrency::WaitFor(buffer->PushMessages(TGuid::Create(), /*offer*/ {}, {{std::move(message)}}, /*onProcessed*/ {}))
        .ThrowOnError();
    EXPECT_EQ(buffer->GetMinOrderingKey(), MakeOrderingKey(TSystemTimestamp(120), TSystemTimestamp(120), /*params*/ {}, /*staleBound*/ ZeroSystemTimestamp));

    auto transferInfo = New<TMessageTransferingInfo>();
    transferInfo->StreamTimestampStatistics[streamId].RegisterMessage(TTimestampStatisticsRegistrationInfo(30));
    buffer->UpdateMessageTransferingInfo(transferInfo);
    EXPECT_EQ(buffer->GetMinOrderingKey(), MakeOrderingKey(TSystemTimestamp(180), TSystemTimestamp(180), /*params*/ {}, /*staleBound*/ ZeroSystemTimestamp));
}

////////////////////////////////////////////////////////////////////////////////

class TInputBufferPushTest
    : public ::testing::Test
{
protected:
    static constexpr ui32 InputIndex = 0;
    static constexpr ui32 OtherIndex = 1;

    const TStreamId Input_{"input"};
    const TStreamId Other_{"other"};
    const TJobId JobId_{TGuid::Create()};
    const TGuid Connection_ = TGuid::Create();
    const TStreamLimitUsageStatePtr OtherUsage_ = MakeLimitState(10'000);
    const std::shared_ptr<TInstant> Now_ = std::make_shared<TInstant>(TInstant::Zero());

    TStreamLimitUsageStatePtr InputUsage_ = MakeLimitState(10'000);
    IInputBufferPtr Buffer_;
    TOfferTiming OfferTiming_ = GetDefaultOfferTiming();

    void SetUp() override
    {
        Buffer_ = CreateBuffer(JobId_, {{Input_, InputUsage_}, {Other_, OtherUsage_}}, GetSyncInvoker());
    }

    IInputBufferPtr CreateBuffer(TJobId jobId, TStreamLimitUsageStateMap limits, IInvokerPtr invoker)
    {
        auto spec = New<TComputationSpec>();
        spec->InputStreamIds = {Input_, Other_};
        auto dynamicSpec = New<TDynamicComputationSpec>();
        dynamicSpec->BatchDuration = TDuration::Zero();
        return CreateInputBuffer(
            jobId,
            std::move(limits),
            /*offeredRateEstimators*/ {},
            spec,
            TComputationId("computation"),
            dynamicSpec,
            std::move(invoker),
            NProfiling::TProfiler{},
            [now = Now_] {
                return *now;
            });
    }

    void SetIdleTimeout(TDuration timeout)
    {
        auto spec = New<TDynamicComputationSpec>();
        spec->BatchDuration = TDuration::Zero();
        spec->InputStreamLimitIdleTimeout = timeout;
        Buffer_->Reconfigure(spec, /*allInputsDrained*/ false);
    }

    IInputBuffer::TPushResult Push(
        TGuid connectionId,
        IInputBuffer::TConnectionOffer offer = {},
        IInputBuffer::TMessageBatches batches = {},
        IInputBuffer::TTransferRequests requests = {},
        IInputBuffer::TReservationPtr reservation = {})
    {
        return NConcurrency::WaitFor(Buffer_->PushMessages(
            connectionId,
            std::move(offer),
            std::move(batches),
            /*onProcessed*/ {},
            OfferTiming_,
            std::move(requests),
            std::move(reservation)))
            .ValueOrThrow();
    }

    IInputBuffer::TPushResult RequestTransfer(TGuid connection, ui64 timestamp, i64 bytes, bool skip = false, i64 headId = 1)
    {
        IInputBuffer::TTransferRequests requests;
        requests[Input_] = {
            .RequestedBytes = skip ? 0 : bytes,
            .HeadBytes = bytes,
            .HeadId = headId,
            .HeadInflatedBytes = bytes / 2,
        };
        return Push(connection, {{Input_, {{TSystemTimestamp(timestamp), bytes / 2}}}}, {}, std::move(requests));
    }

    IInputBuffer::TPushResult Offer(TGuid connectionId, const TStreamId& streamId)
    {
        return Push(connectionId, {{streamId, {{TSystemTimestamp(100), 500}}}});
    }

    void StartOfferRounds(i64 limit, int multiplier = 3, TDuration period = TDuration::Seconds(2))
    {
        *Now_ = TInstant::Zero();
        InputUsage_ = MakeLimitState(limit);
        Buffer_ = CreateBuffer(JobId_, {{Input_, InputUsage_}, {Other_, OtherUsage_}}, GetSyncInvoker());
        SetIdleTimeout(TDuration::Zero());
        auto spec = New<TDynamicMessageDistributorSpec>();
        spec->SendQueueBatchDuration = period;
        spec->OfferRecalculationPeriodMultiplier = multiplier;
        OfferTiming_ = MakeOfferTiming(*spec);
    }

    void RegisterIdlePeers()
    {
        Push(Connection_, {{Input_, {}}});
        for (int index = 1; index < 32; ++index) {
            Push(TGuid::Create(), {{Input_, {}}});
        }
    }

    i64 Poll(TGuid connection, ui64 timestamp, i64 size)
    {
        auto result = Push(connection, {{Input_, {{TSystemTimestamp(timestamp), size}}}});
        for (auto [stream, grant] : result.ConnectionLimits) {
            if (stream == InputIndex) {
                return grant;
            }
        }

        return 0;
    }

    static TInputMessageConstPtr MakeMessage(const TStreamId& streamId, TStringBuf messageId, ui64 timestamp = 100)
    {
        TMessageBuilder builder(streamId, New<NTableClient::TTableSchema>());
        builder.SetMessageId(TMessageId(messageId));
        builder.SetSystemTimestamp(TSystemTimestamp(timestamp));
        builder.SetAlignmentTimestamp(TSystemTimestamp(timestamp));
        builder.SetEventTimestamp(TSystemTimestamp(timestamp));
        return New<TInputMessage>(builder.Finish(), MakeKey(std::string(messageId)));
    }
};

TEST_F(TInputBufferPushTest, TransferReservationSurvivesOfferExpiryAndLimitDecrease)
{
    auto peer = TGuid::Create();
    auto reserve = [&] (TGuid connection, ui64 timestamp) {
        return Push(connection, {{Input_, {{TSystemTimestamp(timestamp), 3000}}}}, {}, {{Input_, {
                        .RequestedBytes = 6000,
                        .HeadBytes = 2000,
                        .HeadInflatedBytes = 1000,
                                                                                                 }}})
            .Reservation;
    };

    auto first = reserve(Connection_, 100);
    ASSERT_TRUE(first);
    EXPECT_EQ(6000, GetOrCrash(first->Bytes, Input_));
    auto second = reserve(peer, 200);
    ASSERT_TRUE(second);
    EXPECT_EQ(3000, GetOrCrash(second->Bytes, Input_));
    EXPECT_EQ(9000, InputUsage_->Read().ReservedBytes);
    EXPECT_EQ(0, InputUsage_->ReadAndResetUsageObservation().MaxAcceptedTransferBytes);

    *Now_ += OfferTiming_.GCTimeout + TDuration::Seconds(1);
    InputUsage_->SetLimitBytes(5000);
    EXPECT_FALSE(reserve(peer, 50));
    EXPECT_TRUE(Offer(peer, Input_).ConnectionLimits.empty());
    EXPECT_THAT(Push(peer, {}, {{MakeMessage(Input_, "ordinary")}}).DeliveryStates, ElementsAre(EMessageDeliveryState::CongestionDeclined));
    first.reset();
    EXPECT_EQ(3000, InputUsage_->Read().ReservedBytes);
    EXPECT_FALSE(reserve(peer, 50));
    second.reset();
    EXPECT_EQ(0, InputUsage_->Read().ReservedBytes);
    auto fresh = reserve(peer, 50);
    ASSERT_TRUE(fresh);
    EXPECT_EQ(4500, GetOrCrash(fresh->Bytes, Input_));
}

TEST_F(TInputBufferPushTest, EarlierTransferGetsReleasedSpaceBeforeLaterPoller)
{
    auto held = RequestTransfer(Connection_, 200, 9000).Reservation;
    ASSERT_TRUE(held);
    auto earlier = TGuid::Create();
    EXPECT_FALSE(RequestTransfer(earlier, 100, 9000).Reservation);
    held.reset();
    EXPECT_FALSE(RequestTransfer(Connection_, 200, 9000).Reservation);
    EXPECT_TRUE(RequestTransfer(earlier, 100, 9000).Reservation);
}

TEST_F(TInputBufferPushTest, TransferPollsUseTheirShareOnceBetweenOfferRounds)
{
    StartOfferRounds(10'000);
    RegisterIdlePeers();

    // A skipped head remains eligible for the next round but reserves no bytes.
    *Now_ += OfferTiming_.RecalculationPeriod;
    EXPECT_FALSE(RequestTransfer(Connection_, 200, 200, /*skip*/ true).Reservation);
    EXPECT_EQ(0, InputUsage_->Read().ReservedBytes);
    const auto earlier = TGuid::Create();
    EXPECT_FALSE(RequestTransfer(earlier, 100, 9000).Reservation);
    auto first = RequestTransfer(Connection_, 200, 200).Reservation;
    ASSERT_TRUE(first);
    EXPECT_EQ(200, InputUsage_->Read().ReservedBytes);
    first.reset();
    EXPECT_FALSE(RequestTransfer(Connection_, 200, 200).Reservation);

    *Now_ += OfferTiming_.RecalculationPeriod;
    EXPECT_FALSE(RequestTransfer(Connection_, 200, 200).Reservation);
    auto full = RequestTransfer(earlier, 100, 9000).Reservation;
    ASSERT_TRUE(full);
    EXPECT_EQ(9000, InputUsage_->Read().ReservedBytes);
    EXPECT_FALSE(RequestTransfer(Connection_, 200, 200).Reservation);

    // The full input must keep reporting demand even if every poll is rejected.
    *Now_ += OfferTiming_.RecalculationPeriod;
    EXPECT_FALSE(RequestTransfer(Connection_, 200, 200).Reservation);
    EXPECT_GE(InputUsage_->Read().PendingInflatedBytes, 100);
    full.reset();
    InputUsage_->SetLimitBytes(20'000);
    EXPECT_TRUE(RequestTransfer(Connection_, 200, 200).Reservation);
}

TEST_F(TInputBufferPushTest, ExhaustedOfferCanUseOnlyItsShareOfSpareTransferSpace)
{
    StartOfferRounds(10'000);
    RegisterIdlePeers();
    *Now_ += OfferTiming_.RecalculationPeriod;
    EXPECT_FALSE(Push(Connection_, {{Input_, {}}}, {}, {{Input_, {}}}).Reservation);

    // With 32 idle senders each gets 281 bytes of the unused window.
    EXPECT_FALSE(RequestTransfer(Connection_, 100, 400).Reservation);
    auto small = RequestTransfer(Connection_, 100, 200).Reservation;
    ASSERT_TRUE(small);
    EXPECT_EQ(200, GetOrCrash(small->Bytes, Input_));
    EXPECT_FALSE(RequestTransfer(Connection_, 100, 200).Reservation);
}

TEST_F(TInputBufferPushTest, TransferShareIsCappedAfterOrdinaryAdmission)
{
    StartOfferRounds(10'000);
    RegisterIdlePeers();
    *Now_ += OfferTiming_.RecalculationPeriod;
    EXPECT_FALSE(RequestTransfer(Connection_, 100, 9000, /*skip*/ true).Reservation);
    Push(TGuid::Create(), {}, {{MakeMessage(Input_, "ordinary")}});
    const auto used = InputUsage_->Read().GetInflatedInflightBytes(InputUsage_->GetInflationPerMessage());
    ASSERT_GT(used, 0);
    EXPECT_FALSE(RequestTransfer(Connection_, 100, 9000).Reservation);

    IInputBuffer::TTransferRequests requests;
    requests[Input_] = {.RequestedBytes = 9000, .HeadBytes = 200, .HeadId = 2, .HeadInflatedBytes = 100};
    auto grant = Push(Connection_, {{Input_, {{TSystemTimestamp(100), 4500}}}}, {}, std::move(requests)).Reservation;
    ASSERT_TRUE(grant);
    EXPECT_EQ(9000 - used, GetOrCrash(grant->Bytes, Input_));
}

TEST_F(TInputBufferPushTest, SkippedOversizedHeadKeepsItsAssignmentUntilReplaced)
{
    StartOfferRounds(1);
    RegisterIdlePeers();
    auto& transfer = InputUsage_->Transfer;
    transfer.Managed = true;
    *Now_ += OfferTiming_.RecalculationPeriod;
    EXPECT_FALSE(RequestTransfer(Connection_, 100, 9000, /*skip*/ true).Reservation);
    EXPECT_EQ(9000, transfer.HeadBytes);
    transfer.AssignedUntil = *Now_ + TDuration::Seconds(1);
    EXPECT_FALSE(RequestTransfer(Connection_, 100, 9000, /*skip*/ false, 2).Reservation);

    *Now_ += OfferTiming_.RecalculationPeriod;
    EXPECT_FALSE(RequestTransfer(Connection_, 100, 9000, /*skip*/ true, 2).Reservation);
    EXPECT_EQ(2, transfer.HeadId);
    transfer.AssignedUntil = *Now_ + TDuration::Seconds(1);
    auto granted = RequestTransfer(Connection_, 100, 9000, /*skip*/ true, 2).Reservation;
    ASSERT_TRUE(granted);
    EXPECT_TRUE(granted->Oversized);
    EXPECT_EQ(2, granted->HeadId);
}

TEST_F(TInputBufferPushTest, TransferAdmissionPreservesPaidPrefixAndChargesOnlyNewMessages)
{
    InputUsage_ = New<TStreamLimitUsageState>(InputMessageExtraTechnicalMemoryCost);
    Buffer_ = CreateBuffer(JobId_, {{Input_, InputUsage_}, {Other_, OtherUsage_}}, GetSyncInvoker());
    auto message = MakeMessage(Input_, "a");
    const auto size = InflatedByteSize(message->ByteSize);
    const auto cost = 2 * size;
    InputUsage_->SetLimitBytes(10 * size);
    // Sharing the uniform bonus with an idle peer prevents it from covering the prefix on its own.
    Push(TGuid::Create(), {{Input_, {}}});
    IInputBuffer::TConnectionOffer offer{{Input_, {{TSystemTimestamp(100), 4 * size}}}};
    auto grant = Push(Connection_, offer, {}, {{Input_, {
                    .RequestedBytes = 3 * cost,
                    .HeadBytes = cost,
                    .HeadInflatedBytes = size,
                                                        }}})
        .Reservation;
    ASSERT_TRUE(grant);
    EXPECT_EQ(3 * cost, InputUsage_->Read().ReservedBytes);

    // The remaining bucket no longer fits, but its prepaid prefix still does.
    InputUsage_->SetLimitBytes(3 * size);
    auto result = Push(Connection_, offer, {{message, message}}, {{Input_, {
                    .RequestedBytes = cost,
                    .CarriedBytes = cost,
                    .CarriedInflatedBytes = size,
                    .MessageBytes = {cost, cost},
                                                                           }}},
        grant);
    EXPECT_THAT(result.DeliveryStates, ElementsAre(EMessageDeliveryState::Accepted, EMessageDeliveryState::Accepted));
    ASSERT_TRUE(result.Reservation);
    EXPECT_EQ(cost, GetOrCrash(result.Reservation->Bytes, Input_));
    ASSERT_EQ(1u, result.ConnectionLimits.size());
    EXPECT_GE(result.ConnectionLimits.front().second, size);
    auto observation = InputUsage_->ReadAndResetUsageObservation();
    EXPECT_EQ(size, observation.Usage.GetInflatedInflightBytes(InputMessageExtraTechnicalMemoryCost));
    EXPECT_EQ(cost, observation.Usage.ReservedBytes);
    EXPECT_EQ(cost, observation.MaxAcceptedTransferBytes);
    grant.reset();
    EXPECT_EQ(cost, InputUsage_->Read().ReservedBytes);
    result.Reservation.reset();
    EXPECT_EQ(0, InputUsage_->Read().ReservedBytes);
}

TEST_F(TInputBufferPushTest, LiveDirectRequestKeepsOnlyTemporaryBytesAfterAdmission)
{
    InputUsage_->SetLimitBytes(1);
    auto message = MakeMessage(Input_, "direct");
    const auto size = InflatedByteSize(message->ByteSize);
    const auto cost = 2 * size;
    auto grant = RequestTransfer(Connection_, 100, cost, /*skip*/ false, /*headId*/ 0).Reservation;
    ASSERT_TRUE(grant);
    ASSERT_TRUE(grant->Oversized);
    grant->RetainTemporaryBytes = true;
    auto result = Push(Connection_, {}, {{message}}, {{Input_, {.MessageBytes = {cost}}}}, grant);
    EXPECT_THAT(result.DeliveryStates, ElementsAre(EMessageDeliveryState::Accepted));
    EXPECT_EQ(size, InputUsage_->Read().ReservedBytes);
    EXPECT_TRUE(InputUsage_->Transfer.InUse);
    grant.reset();
    EXPECT_EQ(0, InputUsage_->Read().ReservedBytes);
    EXPECT_FALSE(InputUsage_->Transfer.InUse);
    EXPECT_EQ(size, InputUsage_->Read().GetInflatedInflightBytes(InputMessageExtraTechnicalMemoryCost));
}

TEST_F(TInputBufferPushTest, TransferReservationForOneOversizedHead)
{
    InputUsage_->SetLimitBytes(0);
    auto request = [&] {
        IInputBuffer::TTransferRequests requests{{Input_, {
                .RequestedBytes = 4000,
                .HeadBytes = 2000,
                .HeadId = 42,
                .HeadInflatedBytes = 1000,
                                                          }}};
        IInputBuffer::TConnectionOffer offer{{Input_, {{TSystemTimestamp(100), 2000}}}};
        if (InputUsage_->GetLimitBytes()) {
            requests[Other_] = GetOrCrash(requests, Input_);
            offer[Other_] = GetOrCrash(offer, Input_);
        }
        return Push(Connection_, std::move(offer), {}, std::move(requests));
    };
    EXPECT_FALSE(request().Reservation);
    EXPECT_EQ(2000, InputUsage_->Read().PendingInflatedBytes);
    InputUsage_->SetLimitBytes(1);
    auto result = request();
    ASSERT_TRUE(result.Reservation);
    EXPECT_TRUE(result.Reservation->Oversized);
    EXPECT_EQ(42, result.Reservation->HeadId);
    EXPECT_EQ(2000, GetOrCrash(result.Reservation->Bytes, Input_));
    EXPECT_EQ(1u, result.Reservation->Bytes.size());
    EXPECT_THAT(result.ConnectionLimits, Contains(Pair(InputIndex, 2000)));
    EXPECT_EQ(0, OtherUsage_->Read().ReservedBytes);
    EXPECT_NE(nullptr, request().Reservation);
    EXPECT_EQ(2000, InputUsage_->Read().ReservedBytes);
    Buffer_.Reset();
    EXPECT_FALSE(result.Reservation->Buffer.Lock());
    result.Reservation.reset();
    EXPECT_EQ(0, InputUsage_->Read().ReservedBytes);
}

TEST_F(TInputBufferPushTest, SparseOffersWaitAtMostOnePeriod)
{
    auto message = MakeMessage(Input_, "a");
    const auto size = InflatedByteSize(message->ByteSize);
    for (int limit : {10'000, 1, 0}) {
        StartOfferRounds(limit);
        RegisterIdlePeers();
        *Now_ = TInstant::Seconds(6) - TDuration::MicroSeconds(1);
        EXPECT_EQ(limit == 10'000 ? 281 : 0, Poll(Connection_, /*timestamp*/ 100, size));
        *Now_ = TInstant::Seconds(6);
        if (limit == 0) {
            EXPECT_EQ(0, Poll(Connection_, /*timestamp*/ 100, size));
            InputUsage_->SetLimitBytes(1);
        }

        EXPECT_GE(Poll(Connection_, /*timestamp*/ 100, size), size);
        EXPECT_THAT(Push(Connection_, /*offer*/ {}, {{message}}).DeliveryStates, ElementsAre(EMessageDeliveryState::Accepted));
    }
}

TEST_F(TInputBufferPushTest, OnlyStreamOffersCountTowardsRound)
{
    StartOfferRounds(/*limit*/ 1);
    RegisterIdlePeers();
    for (int index = 1; index < 32; ++index) {
        Push(Connection_);
        EXPECT_EQ(0, Poll(Connection_, /*timestamp*/ 100, /*size*/ 600));
    }

    EXPECT_EQ(600, Poll(Connection_, /*timestamp*/ 100, /*size*/ 600));
}

TEST_F(TInputBufferPushTest, SilentOfferExpiresWithOrWithoutPolling)
{
    for (int interval : {2, 25}) {
        StartOfferRounds(/*limit*/ 0);
        RegisterIdlePeers();
        auto silent = TGuid::Create();
        InputUsage_->SetLimitBytes(1);
        ASSERT_EQ(600, Poll(silent, /*timestamp*/ 1, /*size*/ 600));
        Offer(silent, Other_);
        const int grantTime = interval == 2 ? 30 : 25;
        for (int second = 0; second < grantTime; second += interval) {
            *Now_ = TInstant::Seconds(second);
            EXPECT_EQ(0, Poll(Connection_, /*timestamp*/ 2, /*size*/ 600));
        }

        *Now_ = TInstant::Seconds(grantTime);
        EXPECT_EQ(600, Poll(Connection_, /*timestamp*/ 2, /*size*/ 600));
        EXPECT_EQ(600, InputUsage_->Read().PendingInflatedBytes);
        EXPECT_THAT(Push(silent).ConnectionLimits, ElementsAre(Pair(OtherIndex, 9000)));
    }
}

TEST_F(TInputBufferPushTest, TimingChangesUseExistingActivityAndRoundTimes)
{
    StartOfferRounds(/*limit*/ 1);
    RegisterIdlePeers();
    auto spec = New<TDynamicMessageDistributorSpec>();
    spec->SendQueueBatchDuration = TDuration::Seconds(2);
    *Now_ = TInstant::Seconds(4);
    EXPECT_EQ(0, Poll(Connection_, /*timestamp*/ 1, /*size*/ 600));
    spec->OfferRecalculationPeriodMultiplier = 2;
    OfferTiming_ = MakeOfferTiming(*spec);
    EXPECT_EQ(600, Poll(Connection_, /*timestamp*/ 1, /*size*/ 600));

    auto peer = TGuid::Create();
    *Now_ = TInstant::Seconds(3);
    Poll(Connection_, /*timestamp*/ 1, /*size*/ 700);
    *Now_ = TInstant::Seconds(7);
    EXPECT_EQ(0, Poll(peer, /*timestamp*/ 2, /*size*/ 600));
    EXPECT_EQ(600, InputUsage_->Read().PendingInflatedBytes);
    spec->SendQueueBatchDuration = TDuration::Seconds(1);
    OfferTiming_ = MakeOfferTiming(*spec);
    EXPECT_EQ(0, Poll(peer, /*timestamp*/ 2, /*size*/ 600));
    EXPECT_EQ(1300, InputUsage_->Read().PendingInflatedBytes);

    spec->OfferGCTimeoutMultiplier = 1;
    OfferTiming_ = MakeOfferTiming(*spec);
    *Now_ = TInstant::Seconds(12);
    EXPECT_EQ(0, Poll(peer, /*timestamp*/ 2, /*size*/ 600));
    spec->PushMessagesTimeout = TDuration::Seconds(9);
    OfferTiming_ = MakeOfferTiming(*spec);
    *Now_ = TInstant::Seconds(14) + TDuration::MicroSeconds(1);
    EXPECT_EQ(600, Poll(peer, /*timestamp*/ 2, /*size*/ 600));
    EXPECT_EQ(600, InputUsage_->Read().PendingInflatedBytes);
}

TEST_F(TInputBufferPushTest, ZeroAndSaturatedOfferTiming)
{
    auto spec = New<TDynamicMessageDistributorSpec>();
    spec->SendQueueBatchDuration = TDuration::Zero();
    spec->PushMessagesTimeout = TDuration::Zero();
    auto timing = MakeOfferTiming(*spec);
    EXPECT_EQ(TDuration::Zero(), timing.RecalculationPeriod);
    EXPECT_EQ(TDuration::Zero(), timing.GCTimeout);

    InputUsage_->SetLimitBytes(1);
    RegisterIdlePeers();
    OfferTiming_ = timing;
    EXPECT_EQ(600, Poll(Connection_, /*timestamp*/ 1, /*size*/ 600));
    auto peer = TGuid::Create();
    EXPECT_EQ(0, Poll(peer, /*timestamp*/ 2, /*size*/ 600));
    *Now_ += TDuration::MicroSeconds(1);
    EXPECT_EQ(600, Poll(peer, /*timestamp*/ 2, /*size*/ 600));

    spec->SendQueueBatchDuration = TDuration::Max();
    spec->PushMessagesTimeout = TDuration::Seconds(10);
    timing = MakeOfferTiming(*spec);
    EXPECT_EQ(TDuration::Max(), timing.RecalculationPeriod);
    EXPECT_EQ(TDuration::Max(), timing.GCTimeout);
}

TEST_F(TInputBufferPushTest, ExtractionCollectsOnlyExpiredConnections)
{
    Offer(Connection_, Input_);
    auto peer = TGuid::Create();
    auto extract = [&] (TStringBuf messageId) {
        Push(peer, /*offer*/ {}, {{MakeMessage(Input_, messageId)}});
        NConcurrency::WaitFor(Buffer_->GetInputBatch({Input_}))
            .ThrowOnError();
    };

    for (int index = 0; index < 20; ++index) {
        extract(ToString(index));
    }

    EXPECT_THAT(Push(Connection_).ConnectionLimits, Contains(Pair(InputIndex, ::testing::Gt(0))));

    OfferTiming_.GCTimeout += TDuration::Seconds(1);
    *Now_ += OfferTiming_.GCTimeout;
    extract("at-deadline");
    EXPECT_THAT(Push(Connection_).ConnectionLimits, Contains(Pair(InputIndex, ::testing::Gt(0))));

    *Now_ += TDuration::MicroSeconds(1);
    extract("past-deadline");
    EXPECT_TRUE(Push(Connection_).ConnectionLimits.empty());
    EXPECT_THAT(Push(peer).ConnectionLimits, ElementsAre(Pair(InputIndex, 9000)));
}

TEST_F(TInputBufferPushTest, SlowSendersKeepTheEarliestGrant)
{
    auto message = MakeMessage(Input_, "a");
    const auto size = InflatedByteSize(message->ByteSize);
    std::vector<TGuid> connections;
    for (int index = 0; index < 16; ++index) {
        connections.push_back(TGuid::Create());
    }

    for (int multiplier : {3, 2}) {
        StartOfferRounds(/*limit*/ 0, multiplier);
        for (int second = 1; second <= 31; ++second) {
            *Now_ = TInstant::Seconds(second);
            if (second == 16) {
                InputUsage_->SetLimitBytes(1);
            }

            const int sender = (second - 1) % 16 + 1;
            const auto timestamp = sender % 2 == 1 ? 16 - sender : 16 + sender;
            EXPECT_EQ(second == 31 ? size : 0, Poll(connections[sender - 1], timestamp, size));
        }

        EXPECT_THAT(Push(connections[14], /*offer*/ {}, {{message}}).DeliveryStates, ElementsAre(EMessageDeliveryState::Accepted));
    }
}

TEST_F(TInputBufferPushTest, ExpiredWinnerYieldsToCurrentSender)
{
    auto message = MakeMessage(Input_, "a");
    const auto size = InflatedByteSize(message->ByteSize);
    auto senderA = TGuid::Create();
    auto senderB = TGuid::Create();
    auto senderC = TGuid::Create();
    auto senderD = TGuid::Create();

    auto check = [&] (int multiplier, int startB, int startC, int startD, int grantTime) {
        StartOfferRounds(/*limit*/ 0, multiplier);
        Poll(senderB, /*timestamp*/ 2, size);
        Poll(senderC, /*timestamp*/ 3, size);
        Poll(senderD, /*timestamp*/ 4, size);
        Poll(senderD, /*timestamp*/ 4, size);

        // Simulate in deciseconds until a sender receives the replacement grant.
        for (int time = 1; time <= grantTime; ++time) {
            *Now_ = TInstant::MilliSeconds(time * 100);
            if (time == 25) {
                InputUsage_->SetLimitBytes(1);
            }

            if (time == 10) {
                EXPECT_EQ(0, Poll(senderA, /*timestamp*/ 1, size));
            }

            if (time % 50 == startB) {
                EXPECT_EQ(0, Poll(senderB, /*timestamp*/ 2, size));
            }

            if ((time - startC) % 30 == 0) {
                EXPECT_EQ(time == grantTime ? size : 0, Poll(senderC, /*timestamp*/ 3, size));
            }

            if ((time - startD) % 30 == 0) {
                EXPECT_EQ(time == grantTime ? size : 0, Poll(senderD, /*timestamp*/ 4, size));
            }
        }

        auto winner = (grantTime - startC) % 30 == 0 ? senderC : senderD;
        EXPECT_THAT(Push(winner, /*offer*/ {}, {{message}}).DeliveryStates, ElementsAre(EMessageDeliveryState::Accepted));
    };

    check(/*multiplier*/ 3, /*startB*/ 21, /*startC*/ 25, /*startD*/ 30, /*grantTime*/ 265);
    check(/*multiplier*/ 2, /*startB*/ 21, /*startC*/ 25, /*startD*/ 30, /*grantTime*/ 295);
    check(/*multiplier*/ 3, /*startB*/ 11, /*startC*/ 2, /*startD*/ 12, /*grantTime*/ 282);
}

TEST_F(TInputBufferPushTest, FastSenderProgressesBetweenAlternatingSlowSenders)
{
    auto message = MakeMessage(Input_, "a");
    const auto size = InflatedByteSize(message->ByteSize);
    for (int multiplier : {3, 2}) {
        StartOfferRounds(/*limit*/ 1, multiplier);
        RegisterIdlePeers();
        const int grantTime = multiplier == 3 ? 30 : 28;
        for (int second = 0; second <= grantTime; second += 2) {
            *Now_ = TInstant::Seconds(second);
            if (second % 16 == 0) {
                EXPECT_EQ(0, Poll(TGuid::Create(), second + 1, size));
            }

            EXPECT_EQ(second == grantTime ? size : 0, Poll(Connection_, /*timestamp*/ 100, size));
        }

        EXPECT_THAT(Push(Connection_, /*offer*/ {}, {{message}}).DeliveryStates, ElementsAre(EMessageDeliveryState::Accepted));
    }
}

TEST_F(TInputBufferPushTest, RoundFrequency)
{
    auto countRounds = [&] (int periodMs, int intervalMs, int multiplier) {
        StartOfferRounds(/*limit*/ 1, multiplier, TDuration::MilliSeconds(periodMs));

        std::vector<TGuid> connections;
        for (int index = 0; index < 100; ++index) {
            connections.push_back(TGuid::Create());
            Poll(connections.back(), /*timestamp*/ 1, /*size*/ 600);
        }

        // Finish the round that began with 64 connections.
        for (int index = 0; index < 28; ++index) {
            Poll(connections[index], /*timestamp*/ 1, /*size*/ 600);
        }

        int rounds = 0;
        auto pending = InputUsage_->Read().PendingInflatedBytes;
        for (int index = 1; index <= 10'000; ++index) {
            *Now_ = TInstant::MilliSeconds(index * intervalMs / 100);
            Poll(connections[index % 100], /*timestamp*/ 1, /*size*/ 600 + index);
            auto nextPending = InputUsage_->Read().PendingInflatedBytes;
            if (pending != nextPending) {
                ++rounds;
                pending = nextPending;
            }
        }

        return rounds;
    };

    EXPECT_EQ(100, countRounds(/*periodMs*/ 100, /*intervalMs*/ 100, /*multiplier*/ 3));
    EXPECT_EQ(100, countRounds(/*periodMs*/ 100, /*intervalMs*/ 300, /*multiplier*/ 3));
    EXPECT_EQ(166, countRounds(/*periodMs*/ 100, /*intervalMs*/ 500, /*multiplier*/ 3));
    EXPECT_EQ(250, countRounds(/*periodMs*/ 100, /*intervalMs*/ 500, /*multiplier*/ 2));
    EXPECT_EQ(100, countRounds(/*periodMs*/ 2000, /*intervalMs*/ 5000, /*multiplier*/ 3));
    EXPECT_EQ(125, countRounds(/*periodMs*/ 2000, /*intervalMs*/ 5000, /*multiplier*/ 2));
}

TEST_F(TInputBufferPushTest, IdleLimitExpiresPerConnectionAndStream)
{
    OfferTiming_.GCTimeout = TDuration::Minutes(11);
    Offer(Connection_, Input_);
    *Now_ += TDuration::Minutes(10) - TDuration::MicroSeconds(1);
    auto peer = TGuid::Create();
    Offer(peer, Input_);
    EXPECT_THAT(Push(Connection_).ConnectionLimits, Contains(Pair(InputIndex, 4500)));

    *Now_ += TDuration::MicroSeconds(1);
    auto result = Offer(Connection_, Other_);
    EXPECT_THAT(result.ConnectionLimits, ElementsAre(Pair(OtherIndex, 9000)));
    EXPECT_THAT(Push(Connection_).ConnectionLimits, ElementsAre(Pair(OtherIndex, 9000)));
    EXPECT_THAT(Push(peer).ConnectionLimits, Contains(Pair(InputIndex, 4500)));

    SetIdleTimeout(TDuration::Zero());
    EXPECT_THAT(Push(Connection_).ConnectionLimits, Contains(Pair(InputIndex, 4500)));
    SetIdleTimeout(TDuration::Minutes(10));
    EXPECT_THAT(Push(Connection_).ConnectionLimits, ElementsAre(Pair(OtherIndex, 9000)));
}

TEST_F(TInputBufferPushTest, OfferRestoresCreditAfterIdleTimeout)
{
    EXPECT_TRUE(Push(Connection_, {{Input_, {}}}).ConnectionLimits.empty());
    Offer(Connection_, Input_);
    *Now_ += TDuration::Minutes(10);
    EXPECT_TRUE(Push(Connection_).ConnectionLimits.empty());

    auto offer = Offer(Connection_, Input_);
    EXPECT_TRUE(offer.DeliveryStates.empty());
    EXPECT_THAT(offer.ConnectionLimits, ElementsAre(Pair(InputIndex, 9000)));

    *Now_ += TDuration::Minutes(1);
    auto message = MakeMessage(Input_, "a");
    auto push = Push(Connection_, /*offer*/ {}, {{message}});
    EXPECT_THAT(push.DeliveryStates, ElementsAre(EMessageDeliveryState::Accepted));
    auto remaining = 9000 - InflatedByteSize(message->ByteSize);
    EXPECT_THAT(push.ConnectionLimits, ElementsAre(Pair(InputIndex, remaining)));

    *Now_ += TDuration::Minutes(9);
    EXPECT_THAT(Push(Connection_).ConnectionLimits, Contains(Pair(InputIndex, remaining)));
    SetIdleTimeout(TDuration::Minutes(9));
    EXPECT_TRUE(Push(Connection_).ConnectionLimits.empty());
    EXPECT_TRUE(Push(Connection_, {{Input_, {}}}).ConnectionLimits.empty());
}

TEST_F(TInputBufferPushTest, RepeatedOfferWhileBlockedRefreshesActivityEvenWithTimeoutDisabled)
{
    InputUsage_->SetLimitBytes(0);
    EXPECT_TRUE(Offer(Connection_, Input_).ConnectionLimits.empty());
    *Now_ += TDuration::Minutes(10);
    SetIdleTimeout(TDuration::Zero());
    EXPECT_TRUE(Offer(Connection_, Input_).ConnectionLimits.empty());

    SetIdleTimeout(TDuration::Minutes(10));
    InputUsage_->SetLimitBytes(10'000);
    Offer(TGuid::Create(), Input_);
    EXPECT_THAT(Push(Connection_).ConnectionLimits, Contains(Pair(InputIndex, 4500)));
}

TEST_F(TInputBufferPushTest, ResidentPeakAfterReset)
{
    InputUsage_->SetLimitBytes(1);
    Offer(Connection_, Input_);
    auto first = MakeMessage(Input_, "a");
    auto result = Push(Connection_, /*offer*/ {}, {{first, first, MakeMessage(Input_, "b")}});
    EXPECT_THAT(
        result.DeliveryStates,
        ElementsAre(
            EMessageDeliveryState::Accepted,
            EMessageDeliveryState::Accepted,
            EMessageDeliveryState::CongestionDeclined));
    auto observation = InputUsage_->ReadAndResetUsageObservation();
    EXPECT_EQ(1, observation.Usage.CumulativeCountIn);
    EXPECT_EQ(first->ByteSize, observation.MaxInflatedInflightBytes);
    EXPECT_EQ(500, observation.Usage.PendingInflatedBytes);

    Push(Connection_, /*offer*/ {}, {{MakeMessage(Other_, "c")}});
    EXPECT_FALSE(InputUsage_->IsUsageObservationCurrent(observation.UpdateVersion));
    auto next = InputUsage_->ReadAndResetUsageObservation();
    EXPECT_EQ(1, next.Usage.CumulativeCountIn);
    EXPECT_EQ(first->ByteSize, next.MaxInflatedInflightBytes);
    EXPECT_EQ(500, next.Usage.PendingInflatedBytes);

    NConcurrency::WaitFor(Buffer_->GetInputBatch({Other_}))
        .ThrowOnError();
    EXPECT_EQ(first->ByteSize, InputUsage_->ReadAndResetMaxInflatedInflightBytes());
    // A single empty batch still triggers peak publication for resident messages.
    Push(Connection_, /*offer*/ {}, {{}});
    EXPECT_EQ(first->ByteSize, InputUsage_->ReadAndResetMaxInflatedInflightBytes());
    NConcurrency::WaitFor(Buffer_->GetInputBatch({Input_}))
        .ThrowOnError();
    EXPECT_EQ(1, InputUsage_->Read().CumulativeCountOut);
    Push(Connection_, /*offer*/ {}, {{}});
    EXPECT_EQ(0, InputUsage_->ReadAndResetMaxInflatedInflightBytes());
}

TEST_F(TInputBufferPushTest, ConnectionLimitsSurviveGrowthAndExpirePerStream)
{
    auto message = MakeMessage(Input_, "a");
    EXPECT_TRUE(Push(Connection_, /*offer*/ {}, {{message}}).ConnectionLimits.empty());
    EXPECT_THAT(Offer(Connection_, Other_).ConnectionLimits, Contains(Pair(OtherIndex, 9000)));
    NConcurrency::WaitFor(Buffer_->GetInputBatch({Input_}))
        .ThrowOnError();
    EXPECT_THAT(Push(Connection_).ConnectionLimits, Contains(Pair(InputIndex, 9000)));

    auto active = TGuid::Create();
    for (int index = 0; index < 20; ++index) {
        Offer(active, Input_);
    }

    EXPECT_THAT(Push(Connection_).ConnectionLimits, Contains(Pair(InputIndex, ::testing::Gt(0))));

    *Now_ += GetDefaultOfferTiming().GCTimeout + TDuration::MicroSeconds(1);
    Offer(active, Input_);
    EXPECT_THAT(Push(Connection_).ConnectionLimits, ElementsAre(Pair(OtherIndex, 9000)));

    Offer(active, Other_);

    EXPECT_TRUE(Push(Connection_).ConnectionLimits.empty());

    Offer(Connection_, Other_);
    OtherUsage_->SetLimitBytes(1'000'000);
    for (int index = 0; index < 100; ++index) {
        Offer(TGuid::Create(), Other_);
        Offer(Connection_, Other_);
    }

    EXPECT_THAT(Push(Connection_).ConnectionLimits, Contains(Pair(OtherIndex, ::testing::Gt(0))));
    OtherUsage_->SetLimitBytes(0);
    Offer(active, Other_);
    EXPECT_TRUE(Push(Connection_).ConnectionLimits.empty());
}

TEST_F(TInputBufferPushTest, PushReturnsDeliveryStatesInRecordOrder)
{
    InputUsage_->SetLimitBytes(1);
    auto result = Push(
        Connection_,
        {{Input_, {{TSystemTimestamp(100), 500}}}},
        {{MakeMessage(Input_, "a")}, {MakeMessage(Input_, "b")}});
    EXPECT_THAT(result.DeliveryStates, ElementsAre(EMessageDeliveryState::Accepted, EMessageDeliveryState::CongestionDeclined));
    EXPECT_TRUE(result.ConnectionLimits.empty());
}

TEST_F(TInputBufferPushTest, PushRpcUsesReceiverOfferTiming)
{
    auto queue = New<NConcurrency::TActionQueue>("MessageService");
    InputUsage_->SetLimitBytes(1);
    Buffer_ = CreateBuffer(JobId_, {{Input_, InputUsage_}, {Other_, OtherUsage_}}, queue->GetInvoker());
    RegisterIdlePeers();
    auto manager = CreateInputManager();
    manager->AddJob(JobId_, Buffer_);
    auto jobDirectory = CreateJobDirectory(/*converterCache*/ nullptr, NLogging::TLogger());
    auto state = New<TVersionedStreamSpecStorageState>();
    auto streamSpec = New<TStreamSpec>();
    streamSpec->Schema = New<NTableClient::TTableSchema>();
    state->GetValue()->StreamSpecs[Input_][TStreamSpecId(1)] = streamSpec;
    auto storage = New<TStreamSpecStorage>(state, /*converterCache*/ nullptr);
    auto service = CreateMessageService(manager, jobDirectory, /*authenticator*/ nullptr, storage, queue->GetInvoker());
    auto server = NRpc::CreateLocalServer();
    server->RegisterService(service);
    server->Start();

    TMessageServiceProxy proxy(NRpc::CreateLocalChannel(server));
    auto poll = [&] (int timestamp) {
        auto request = proxy.PushMessages();
        auto* job = request->add_jobs();
        NYT::ToProto(job->mutable_job_id(), JobId_);
        auto* offer = job->add_offers();
        offer->set_stream_spec_id(ToProto(TStreamSpecId(1)));
        offer->add_min_order_timestamps(timestamp);
        offer->add_inflated_byte_sizes(600);
        request->Attachments().push_back(TMessageBatchSerializer(storage->GetStreamSpecs()).Finish());
        auto reply = NConcurrency::WaitFor(request->Invoke())
            .ValueOrThrow();
        TConnectionGrants grants;
        grants.AddJob(JobId_, BuildInputStreamOrder({Input_, Other_}));
        return grants.Decode(reply->Attachments());
    };

    auto spec = New<TDynamicMessageDistributorSpec>();
    spec->SendQueueBatchDuration = TDuration::Seconds(2);
    service->Reconfigure(*spec);
    *Now_ = TInstant::Seconds(4);
    EXPECT_EQ(0, poll(/*timestamp*/ 200));
    spec->OfferRecalculationPeriodMultiplier = 2;
    service->Reconfigure(*spec);
    EXPECT_EQ(1, poll(/*timestamp*/ 100));

    spec->OfferGCTimeoutMultiplier = 1;
    service->Reconfigure(*spec);
    *Now_ = TInstant::Seconds(16);
    EXPECT_EQ(0, poll(/*timestamp*/ 300));
    *Now_ = TInstant::Seconds(20);
    EXPECT_EQ(1, poll(/*timestamp*/ 400));

    NConcurrency::WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TInputBufferPushTest, PushRpcPreservesSlotsAcrossRepeatedAndUnknownJobs)
{
    using NYT::ToProto;

    InputUsage_->SetLimitBytes(1);
    auto queue = New<NConcurrency::TActionQueue>("MessageService");
    auto buffer = CreateBuffer(JobId_, {{Input_, InputUsage_}, {Other_, OtherUsage_}}, queue->GetInvoker());
    const TJobId offerOnlyJobId(TGuid::Create());
    auto offerOnlyBuffer = CreateBuffer(
        offerOnlyJobId,
        {{Input_, MakeLimitState(20'000)}, {Other_, MakeLimitState(10'000)}},
        queue->GetInvoker());
    auto manager = CreateInputManager();
    manager->AddJob(JobId_, buffer);
    manager->AddJob(offerOnlyJobId, offerOnlyBuffer);

    auto spec = New<TStreamSpec>();
    spec->Schema = New<NTableClient::TTableSchema>();
    auto state = New<TVersionedStreamSpecStorageState>();
    state->GetValue()->StreamSpecs[Input_][TStreamSpecId(1)] = spec;
    auto otherSpec = New<TStreamSpec>();
    otherSpec->Schema = New<NTableClient::TTableSchema>();
    state->GetValue()->StreamSpecs[Other_][TStreamSpecId(2)] = otherSpec;
    state->GetValue()->GroupBySchemas[buffer->GetComputationId()] = spec->Schema;
    auto storage = New<TStreamSpecStorage>(state, CreatePayloadConverterCache(/*evaluatorCache*/ nullptr));
    auto jobStorage = storage->GetComputationStreamSpecStorage(buffer->GetComputationId());

    const TJobId sourceJobId(TGuid::Create());
    const TJobId deadSourceJobId(TGuid::Create());
    auto layout = New<TFlowLayout>();
    auto control = New<TPersistedStateControl<std::string>>(New<TNullStorageHandler<std::string>>());
    layout->AttachToControl(control);
    control->Recover();
    layout->StartMutation();
    auto sourceJob = New<TJob>();
    sourceJob->JobId = sourceJobId;
    layout->Jobs.emplace(sourceJobId, sourceJob);
    layout->CommitMutation();
    auto jobDirectory = CreateJobDirectory(/*converterCache*/ nullptr, NLogging::TLogger());
    jobDirectory->Reconfigure(layout, New<TPipelineSpec>());

    auto server = NRpc::CreateLocalServer();
    server->RegisterService(CreateMessageService(manager, jobDirectory, /*authenticator*/ nullptr, storage, queue->GetInvoker()));
    server->Start();

    TMessageServiceProxy proxy(NRpc::CreateLocalChannel(server));
    auto request = proxy.PushMessages();
    request->set_source_layout_version(layout->GetVersion().Underlying());
    TMessageBatchSerializer serializer(storage->GetStreamSpecs());
    auto addJob = [&] (TJobId jobId) {
        auto* job = request->add_jobs();
        ToProto(job->mutable_job_id(), jobId);
        return job;
    };
    auto addRecord = [&] (NProto::TReqPushMessages::TJobData* job, TJobId source, TStringBuf messageId) {
        job->add_source_job_ids(source.Underlying().Parts64[0]);
        job->add_source_job_ids(source.Underlying().Parts64[1]);
        job->add_source_run_indexes(job->message_count());
        job->add_source_run_lengths(1);
        job->set_message_count(job->message_count() + 1);

        TMessageBuilder builder(Input_, spec->Schema);
        builder.SetMessageId(TMessageId(messageId));
        builder.SetSystemTimestamp(TSystemTimestamp(100));
        builder.SetAlignmentTimestamp(TSystemTimestamp(100));
        builder.SetEventTimestamp(TSystemTimestamp(100));
        serializer.AddMessage(New<TOutputMessage>(builder.Finish(), jobStorage));
    };
    auto unknownJobId = TJobId(TGuid::Create());
    addRecord(addJob(JobId_), sourceJobId, "a");
    addRecord(addJob(unknownJobId), sourceJobId, "x");
    auto* offerOnlyJob = addJob(offerOnlyJobId);
    auto* inputOffer = offerOnlyJob->add_offers();
    inputOffer->set_stream_spec_id(ToProto(TStreamSpecId(1)));
    inputOffer->add_min_order_timestamps(100);
    inputOffer->add_inflated_byte_sizes(1024);
    auto* repeatedJob = addJob(JobId_);
    addRecord(repeatedJob, deadSourceJobId, "removed");
    addRecord(repeatedJob, sourceJobId, "b");
    auto* offer = repeatedJob->add_offers();
    offer->set_stream_spec_id(ToProto(TStreamSpecId(2)));
    offer->add_min_order_timestamps(100);
    offer->add_inflated_byte_sizes(500);
    request->Attachments().push_back(serializer.Finish());

    auto response = NConcurrency::WaitFor(request->Invoke())
        .ValueOrThrow();
    TConnectionGrants grants;
    auto order = BuildInputStreamOrder({Other_, Input_});
    grants.AddJob(JobId_, order);
    grants.AddJob(unknownJobId, /*inputStreamOrder*/ {});
    grants.AddJob(offerOnlyJobId, order);
    grants.AddJob(JobId_, order);
    EXPECT_EQ(2, grants.Decode(response->Attachments()));
    EXPECT_TRUE(response->Attachments()[0].Empty());
    auto* job = grants.FindJob(JobId_);
    ASSERT_NE(nullptr, job);
    EXPECT_THAT(job->Limits.ToVector(), ElementsAre(0, 9000));
    auto* offerOnlyGrants = grants.FindJob(offerOnlyJobId);
    ASSERT_NE(nullptr, offerOnlyGrants);
    EXPECT_THAT(offerOnlyGrants->Limits.ToVector(), ElementsAre(18'000, 0));
    EXPECT_FALSE(response->layout_mismatch());
    EXPECT_THAT(
        response->message_states(),
        ElementsAre(
            ToProto(EMessageDeliveryState::Accepted),
            ToProto(EMessageDeliveryState::Declined),
            ToProto(EMessageDeliveryState::Declined),
            ToProto(EMessageDeliveryState::CongestionDeclined)));
    auto batch = NConcurrency::WaitFor(buffer->GetInputBatch({Input_}))
        .ValueOrThrow();
    ASSERT_EQ(1u, batch.size());
    EXPECT_EQ(TMessageId("a"), batch.front()->MessageId);

    for (bool includeUnknown : {true, false}) {
        auto probe = proxy.PushMessages();
        ToProto(probe->mutable_connection_id(), TGuid::Create());
        grants.Clear();
        if (includeUnknown) {
            ToProto(probe->add_jobs()->mutable_job_id(), unknownJobId);
            grants.AddJob(unknownJobId, /*inputStreamOrder*/ {});
        }

        probe->Attachments().push_back(TMessageBatchSerializer(storage->GetStreamSpecs()).Finish());
        auto reply = NConcurrency::WaitFor(probe->Invoke())
            .ValueOrThrow();
        EXPECT_TRUE(reply->reset());
        EXPECT_EQ(0, grants.Decode(reply->Attachments()));
        EXPECT_TRUE(reply->Attachments()[0].Empty());
    }

    NConcurrency::WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TInputBufferPushTest, PushPreservesRecordBoundariesAndReturnsRemainingCredit)
{
    auto first = MakeMessage(Input_, "a", /*timestamp*/ 100);
    auto second = MakeMessage(Input_, "b", /*timestamp*/ 110);
    auto result = Push(
        Connection_,
        {{Input_, {{TSystemTimestamp(100), 500}}}},
        {{first}, {second}});
    EXPECT_THAT(result.DeliveryStates, ElementsAre(EMessageDeliveryState::Accepted, EMessageDeliveryState::Accepted));
    auto remaining = 9000 - InflatedByteSize(first->ByteSize) - InflatedByteSize(second->ByteSize);
    EXPECT_THAT(result.ConnectionLimits, ElementsAre(Pair(InputIndex, remaining)));

    Push(Connection_, /*offer*/ {}, {{MakeMessage(Other_, "c", /*timestamp*/ 100)}});
    Push(Connection_, /*offer*/ {}, {{MakeMessage(Other_, "d", /*timestamp*/ 110)}});
    InputUsage_->SetDiagnosticsEnabled(true);
    OtherUsage_->SetDiagnosticsEnabled(true);
    Offer(Connection_, Input_);
    Offer(Connection_, Other_);
    auto input = InputUsage_->ReadInputBufferDiagnostics();
    auto other = OtherUsage_->ReadInputBufferDiagnostics();
    ASSERT_TRUE(input && other);
    EXPECT_EQ(other->OfferedRateEstimate.FirstAcceptedTimestamp, input->OfferedRateEstimate.FirstAcceptedTimestamp);
    EXPECT_DOUBLE_EQ(other->OfferedRateEstimate.DecayedBytes, input->OfferedRateEstimate.DecayedBytes);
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
        NConcurrency::WaitFor(Buffer_->PushMessages(TGuid::Create(), /*offer*/ {}, {{std::move(message)}}, /*onProcessed*/ {}))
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
    IInputBuffer::TConnectionStreamOffer streamOffer{
        {TSystemTimestamp(1020), 1'000},
        {TSystemTimestamp(1010), 1'000},
    };
    NConcurrency::WaitFor(buffer->PushMessages(
        connectionId,
        {{streamId, streamOffer}, {otherStreamId, streamOffer}},
        /*batches*/ {},
        /*onProcessed*/ {}))
        .ThrowOnError();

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
        NConcurrency::WaitFor(buffer->PushMessages(connectionId, /*offer*/ {}, {{std::move(message)}}, std::move(onProcessed)))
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
