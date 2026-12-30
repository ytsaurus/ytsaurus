#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/companion/companion_ordered_source.h>

#include <yt/yt/flow/library/cpp/companion/manager/companion_manager.h>

#include <yt/yt/flow/library/cpp/companion/server/server.h>

#include <yt/yt/flow/library/cpp/common/payload.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/common/unittests/mock/source_context.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/state.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/ephemeral_node_factory.h>

#include <atomic>
#include <iterator>

namespace NYT::NFlow::NCompanion {
namespace {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;

using NCompanionServer::TOrderedSourceReadBatch;

using testing::_;
using testing::Return;

////////////////////////////////////////////////////////////////////////////////

class TTestManager
    : public TCompanionManager
{
public:
    using TCompanionManager::CompanionConfig_;
    using TCompanionManager::TCompanionManager;
};

class TTestTimeProvider
    : public TFakeTimeProvider
{
public:
    TFuture<TGlobalUniqueSeqNo> GenerateGlobalUniqueSeqNo() const override
    {
        return MakeFuture(TGlobalUniqueSeqNo{
            .Timestamp = TSystemTimestamp(1'785'000'000),
            .UniqueSeqNo = TUniqueSeqNo(Next_++),
        });
    }

private:
    mutable std::atomic<ui64> Next_ = 1ULL << 63;
};

class TMockOrderedSource
    : public NCompanionServer::IHostedOrderedSource
{
public:
    MOCK_METHOD(bool, IsReplayStable, (), (const, override));
    MOCK_METHOD(std::vector<int>, ListPartitions, (), (override));
    MOCK_METHOD(TOrderedSourcePartitionInfo, DescribePartition, (const TOrderedSourcePartitionQuery&), (override));
    MOCK_METHOD(TOrderedSourceReadBatch, Read, (const TOrderedSourceReadRequest&), (override));
    MOCK_METHOD(i64, AdvanceConsumer, (int, i64), (override));
};

TOrderedSourceReadBatch MakeBatch(i64 from, i64 count)
{
    TOrderedSourceReadBatch batch;
    batch.Schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Int64)});
    for (i64 index = 0; index < count; ++index) {
        TPayloadBuilder builder(batch.Schema);
        builder.Set(from + index, "value");
        batch.Records.push_back({
            .Offset = from + index,
            .WriteTimestamp = TSystemTimestamp(100),
            .EventTimestamp = TSystemTimestamp(99),
            .WriteTimeMilliseconds = 100123,
            .Payload = builder.Finish(),
        });
    }
    return batch;
}

void WaitUntil(auto predicate)
{
    auto deadline = TInstant::Now() + TDuration::Seconds(5);
    while (!predicate()) {
        THROW_ERROR_EXCEPTION_IF(TInstant::Now() >= deadline, "Timed out waiting for the companion source");
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(5));
    }
}

////////////////////////////////////////////////////////////////////////////////

class TCompanionOrderedSourceTest
    : public testing::Test
{
protected:
    const TActionQueuePtr Queue_ = New<TActionQueue>("CompanionSource");
    const TIntrusivePtr<TMockOrderedSource> Connector_ = New<testing::NiceMock<TMockOrderedSource>>();
    const TSourceSpecPtr Spec_ = New<TSourceSpec>();
    const TMessageBatcherSettingsPtr Settings_ = New<TMessageBatcherSettings>();
    const ITimeProviderPtr Clock_ = New<TTestTimeProvider>();
    TStateManagerMockPtr State_ = New<TStateManagerMock>();
    TIntrusivePtr<TTestManager> Manager_;
    NCompanionServer::TCompanionServerPtr Server_;
    TCompanionOrderedSourcePtr Source_;
    IStatusProfilerPtr Status_;
    std::atomic<int> DescriptionCount_ = 0;

    void SetUp() override
    {
        Spec_->SourceClassName = TypeName<TCompanionOrderedSource>();
        Spec_->Parameters = ConvertTo<IMapNodePtr>(NYson::TYsonStringBuf(R"({
            connector_class=TestSource;
            connector_parameters={name=test};
            source_identity=[cluster;"//queue"];
            list_partitions_period=50;
        })"));
        ON_CALL(*Connector_, DescribePartition(_))
            .WillByDefault(Return(TOrderedSourcePartitionInfo{.EndOffset = 2}));
    }

    void Run(auto callback)
    {
        WaitFor(BIND(std::move(callback))
                .AsyncVia(Queue_->GetInvoker())
                .Run()
                .WithTimeout(TDuration::Seconds(15)))
            .ThrowOnError();
    }

    void TearDown() override
    {
        if (Source_) {
            Source_->Terminate();
            Run([&] {
                Source_.Reset();
            });
        }
        if (Server_) {
            Server_->Stop();
        }
        Queue_->Shutdown();
    }

    void StartServer(TDuration timeout = TDuration::Seconds(10))
    {
        auto parameters = New<TCompanionManagerParameters>();
        parameters->Transport = ECompanionTransport::YTRpc;
        parameters->Timeout = timeout;
        auto context = New<TResourceContext>();
        context->ResourceId = CompanionManagerAlias;
        context->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
        context->ResourceSpec = New<TResourceSpec>();
        context->ResourceSpec->ResourceClassName = TypeName<TCompanionManager>();
        context->ResourceSpec->Parameters = ConvertTo<IMapNodePtr>(parameters);
        context->Invoker = Queue_->GetInvoker();
        context->StatusProfiler = CreateSyncStatusProfiler();
        auto dynamic = New<TDynamicResourceContext>();
        dynamic->DynamicResourceSpec = New<TDynamicResourceSpec>();
        Manager_ = New<TTestManager>(context, dynamic);

        NCompanionServer::TPipeline pipeline;
        pipeline.AddOrderedSource("TestSource", BIND([connector = Connector_] (const NCompanionServer::TOrderedSourceContext& context) -> NCompanionServer::IHostedOrderedSourcePtr {
            EXPECT_THAT(context.SourceIdentity, testing::ElementsAre("cluster", "//queue"));
            EXPECT_EQ(context.Parameters->GetChildValueOrThrow<std::string>("name"), "test");
            return connector;
        }));
        Server_ = New<NCompanionServer::TCompanionServer>(Manager_->CompanionConfig_, std::move(pipeline));
        Server_->Start();
    }

    void InitSource(bool stable = false, bool draining = false)
    {
        auto context = CreateTestSourceContext(Queue_->GetInvoker());
        context->StaticResources[CompanionManagerAlias] = Manager_;
        context->TimeProvider = Clock_;
        context->SourceKey = MakeKey(TStringBuf("test"), 3);
        context->SourceSpec = Spec_;
        context->SourceStreamId = "input";
        Status_ = context->StatusProfiler;
        auto dynamic = New<TDynamicSourceContext>();
        dynamic->DynamicSourceSpec = New<TDynamicSourceSpec>();
        dynamic->DynamicSourceSpec->Draining = draining;
        dynamic->DynamicSourceSpec->Parameters = ConvertTo<IMapNodePtr>(NYson::TYsonStringBuf("{unavailable_threshold=100}"));
        dynamic->DynamicPartitionSpec = GetEphemeralNodeFactory()->CreateMap();
        Source_ = New<TCompanionOrderedSource>(context, dynamic);
        if (stable) {
            Source_->EnableStableReadGroups();
        }
        Source_->Init(State_->CreateContext());
    }

    void WaitForBacklog(i64 minReadyCount = 1)
    {
        WaitUntil([&] {
            return Source_->BuildInflight()->InflightMetrics->ReadyCount >= minReadyCount;
        });
    }

    void WaitForUpdateCycle()
    {
        // The second description starts only after the previous cycle has finished advancing.
        const auto initial = DescriptionCount_.load();
        WaitUntil([&] {
            return DescriptionCount_.load() >= initial + 2;
        });
    }

    std::vector<ISource::TMessageBatch> Read()
    {
        return WaitFor(Source_->GetNextBatch(Settings_))
            .ValueOrThrow();
    }

    void Sync()
    {
        Source_->Sync();
        State_->Sync();
    }

    void CommitWithFirstBatchPending(const std::vector<ISource::TMessageBatch>& batches)
    {
        for (const auto& batch : batches) {
            Source_->MarkPublished(batch.Cookie);
        }
        // Swift holds the first cookie until the entire group has been delivered.
        for (int index = 1; index < std::ssize(batches); ++index) {
            Source_->MarkPersisted(batches[index].Cookie);
        }
        Sync();
        Source_->Commit();
    }

    void RestoreSource(bool stable, bool draining = false)
    {
        Source_->Terminate();
        auto restored = New<TStateManagerMock>();
        restored->SetStorage(State_->GetStorage());
        State_ = std::move(restored);
        InitSource(stable, draining);
    }

    void CheckConsumerRecovery(bool alreadyAdvanced)
    {
        Spec_->Parameters->AddChild("update_info_period", ConvertToNode(50));
        auto advancing = NewPromise<void>();
        auto reconciled = NewPromise<void>();
        EXPECT_CALL(*Connector_, DescribePartition(_))
            .WillRepeatedly([this, advancing, reconciled, alreadyAdvanced] (const auto&) {
                ++DescriptionCount_;
                const bool caughtUp = (advancing.IsSet() && alreadyAdvanced) || reconciled.IsSet();
                return TOrderedSourcePartitionInfo{.ConsumerOffset = caughtUp ? 2 : 0, .EndOffset = 3};
            });
        auto batch = MakeBatch(/*from*/ 0, /*count*/ 2);
        batch.Records.back().EventWatermark = TSystemTimestamp(98);
        EXPECT_CALL(*Connector_, Read(_)).WillOnce(Return(batch));
        EXPECT_CALL(*Connector_, AdvanceConsumer(3, 2))
            .Times(alreadyAdvanced ? 1 : 2)
            .WillRepeatedly([advancing, reconciled] (int, i64 target) {
                if (advancing.TrySet()) {
                    // Lose the first reply after the checkpoint has been committed.
                    WaitFor(NewPromise<void>().ToFuture())
                        .ThrowOnError();
                } else {
                    reconciled.Set();
                }
                return target;
            });
        StartServer();
        Run([&] {
            InitSource();
            WaitForBacklog();
            auto messages = Read();
            ASSERT_EQ(messages.size(), 2u);
            EXPECT_EQ(GetColumnValue<i64>(messages[1].Messages.at(0), "value"), 1);
            EXPECT_EQ(Source_->GetReadEventWatermark(), TSystemTimestamp(98));
            CommitWithFirstBatchPending(messages);
            EXPECT_FALSE(Source_->GetPersistedEventWatermark());

            Source_->MarkPersisted(messages[0].Cookie);
            Sync();
            Source_->Commit();
            EXPECT_EQ(Source_->GetPersistedEventWatermark(), TSystemTimestamp(98));
            WaitFor(advancing.ToFuture())
                .ThrowOnError();
            RestoreSource(/*stable*/ false);
            // Check the restored cursor before the first description can move it.
            EXPECT_EQ(Source_->BuildInflight()->InflightMetrics->ReadyCount, 1);
            EXPECT_EQ(Source_->GetPersistedEventWatermark(), TSystemTimestamp(98));
            EXPECT_EQ(Source_->GetReadEventWatermark(), TSystemTimestamp(98));
            WaitForUpdateCycle();
            EXPECT_EQ(reconciled.IsSet(), !alreadyAdvanced);
            EXPECT_EQ(Source_->BuildInflight()->InflightMetrics->ReadyCount, 1);
        });
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TCompanionOrderedSourceTest, RequiresPositiveUpdatePeriod)
{
    using TParametersPtr = TIntrusivePtr<TCompanionOrderedSourceParameters>;
    EXPECT_EQ(ConvertTo<TParametersPtr>(Spec_->Parameters)->UpdateInfoPeriod, TDuration::Seconds(15));
    Spec_->Parameters->AddChild("update_info_period", ConvertToNode(0));
    EXPECT_THROW_WITH_SUBSTRING(ConvertTo<TParametersPtr>(Spec_->Parameters), "update_info_period must be positive");
}

TEST_F(TCompanionOrderedSourceTest, ListsPartitionsAndRestoresLastValidTopology)
{
    EXPECT_CALL(*Connector_, ListPartitions())
        .WillOnce(Return(std::vector{5, 3}))
        .WillRepeatedly(Return(std::vector{3, 3}));
    StartServer();
    Run([&] {
        auto createController = [&] {
            auto context = New<TSourceControllerContext>();
            context->SourceSpec = Spec_;
            context->StaticResources[CompanionManagerAlias] = Manager_;
            context->Invoker = Queue_->GetInvoker();
            Status_ = context->StatusProfiler = CreateSyncStatusProfiler();
            auto dynamic = New<TDynamicSourceControllerContext>();
            dynamic->DynamicSourceSpec = New<TDynamicSourceSpec>();
            auto controller = New<TCompanionOrderedSourceController>(context, dynamic);
            controller->Init(State_->CreateContext());
            return controller;
        };
        auto controller = createController();
        const auto identity = MakeSourceIdentity({"cluster", "//queue"});
        EXPECT_EQ(controller->GetSourceIdentity(), identity);
        EXPECT_FALSE(controller->ListKeys());
        WaitUntil([&] {
            return controller->ListKeys().has_value();
        });
        WaitUntil([&] {
            return !Status_->GetStatus().Errors.empty();
        });
        State_->Sync();
        controller.Reset();
        controller = createController();
        auto keys = controller->ListKeys();
        ASSERT_TRUE(keys);
        ASSERT_EQ(keys->size(), 2u);
        EXPECT_TRUE(keys->contains(MakeKey(TStringBuf(identity), 3)));
        EXPECT_TRUE(keys->contains(MakeKey(TStringBuf(identity), 5)));
    });
}

TEST_F(TCompanionOrderedSourceTest, AdvancesOnlyAfterCommitAndRetriesUnconfirmedOffset)
{
    Spec_->Parameters->AddChild("write_time_column", ConvertToNode("written"));
    Spec_->Parameters->AddChild("update_info_period", ConvertToNode(50));
    auto confirmed = NewPromise<void>();
    EXPECT_CALL(*Connector_, DescribePartition(_))
        .WillRepeatedly([this, confirmed] (const TOrderedSourcePartitionQuery& query) {
            ++DescriptionCount_;
            EXPECT_EQ(query.PartitionIndex, 3);
            EXPECT_FALSE(query.Finite);
            return TOrderedSourcePartitionInfo{.ConsumerOffset = confirmed.IsSet() ? 14 : 10, .AvailableFrom = 11, .EndOffset = 14};
        });
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce([] (const TOrderedSourceReadRequest& request) {
            EXPECT_EQ(request.PartitionIndex, 3);
            EXPECT_EQ(request.FromOffset, 11);
            auto batch = MakeBatch(/*from*/ 11, /*count*/ 2);
            batch.Records.back().Payload.reset();
            batch.Records.back().EventWatermark = TSystemTimestamp(98);
            return batch;
        });
    auto advanced = NewPromise<void>();
    auto allowRetry = NewPromise<void>();
    EXPECT_CALL(*Connector_, AdvanceConsumer(3, 13))
        .WillOnce([advanced] (int, i64) {
            advanced.Set();
            return 12;
        })
        .WillOnce([confirmed, allowRetry] (int, i64) {
            WaitFor(allowRetry.ToFuture())
                .ThrowOnError();
            confirmed.Set();
            return 14;
        });
    StartServer();
    Run([&] {
        InitSource();
        WaitForBacklog();
        auto batch = Read();
        ASSERT_EQ(batch.size(), 1u);
        const auto& message = batch.front().Messages.at(0);
        EXPECT_EQ(GetColumnValue<i64>(message, "value"), 11);
        EXPECT_EQ(GetColumnValue<ui64>(message, "written"), 100123u);
        EXPECT_EQ(message->SystemTimestamp, TSystemTimestamp(100));
        EXPECT_EQ(message->EventTimestamp, TSystemTimestamp(99));
        EXPECT_EQ(Source_->GetReadEventWatermark(), TSystemTimestamp(98));
        Source_->MarkPublished(batch.front().Cookie);
        Source_->MarkPersisted(batch.front().Cookie);
        Sync();
        WaitForUpdateCycle();
        EXPECT_FALSE(advanced.IsSet());
        Source_->Commit();
        WaitUntil([&] {
            return Status_->GetStatus().Errors.contains("/companion_connector/advance_consumer");
        });
        EXPECT_TRUE(advanced.IsSet());
        EXPECT_THAT(ToString(Status_->GetStatus().Errors.at("/companion_connector/advance_consumer")),
            testing::HasSubstr("confirmed consumer offset 12 below target 13"));
        allowRetry.Set();
        WaitUntil([&] {
            return confirmed.IsSet() && Status_->GetStatus().Errors.empty();
        });
        EXPECT_EQ(Source_->BuildInflight()->InflightMetrics->ReadyCount, 0);
    });
}

TEST_F(TCompanionOrderedSourceTest, ReconcilesLaggingConsumerFromCheckpoint)
{
    CheckConsumerRecovery(/*alreadyAdvanced*/ false);
}

TEST_F(TCompanionOrderedSourceTest, SkipsAlreadyConfirmedOffsetAfterRestart)
{
    CheckConsumerRecovery(/*alreadyAdvanced*/ true);
}

TEST_F(TCompanionOrderedSourceTest, FiniteReadEchoesEmptyTokenUntilEndIsConfirmed)
{
    Spec_->Parameters->AddChild("finite", ConvertToNode(true));
    Spec_->Parameters->AddChild("update_info_period", ConvertToNode(50));
    auto echoed = NewPromise<void>();
    auto release = NewPromise<void>();
    EXPECT_CALL(*Connector_, DescribePartition(_))
        .WillOnce([] (const TOrderedSourcePartitionQuery& query) {
            EXPECT_TRUE(query.Finite);
            EXPECT_FALSE(query.ReadStartToken);
            return TOrderedSourcePartitionInfo{.ReadStartToken = ""};
        })
        .WillRepeatedly([echoed, release] (const TOrderedSourcePartitionQuery& query) {
            EXPECT_TRUE(query.Finite);
            EXPECT_EQ(query.ReadStartToken, "");
            echoed.TrySet();
            WaitFor(release.ToFuture())
                .ThrowOnError();
            return TOrderedSourcePartitionInfo{.EndOffset = 0, .ReadStartToken = ""};
        });
    StartServer();
    Run([&] {
        InitSource();
        WaitFor(echoed.ToFuture())
            .ThrowOnError();
        EXPECT_FALSE(Source_->BuildInflight()->Empty);
        release.Set();
        WaitUntil([&] {
            return Source_->BuildInflight()->Empty;
        });
    });
}

TEST_F(TCompanionOrderedSourceTest, FiniteReadWaitsForEndToCoverNewArrivals)
{
    Spec_->Parameters->AddChild("finite", ConvertToNode(true));
    Spec_->Parameters->AddChild("update_info_period", ConvertToNode(50));
    auto advanced = NewPromise<void>();
    auto confirmEnd = NewPromise<void>();
    EXPECT_CALL(*Connector_, DescribePartition(_))
        .WillOnce(Return(TOrderedSourcePartitionInfo{.EndOffset = 1, .ReadStartToken = "start"}))
        .WillRepeatedly([this, advanced, confirmEnd] (const TOrderedSourcePartitionQuery& query) {
            ++DescriptionCount_;
            EXPECT_TRUE(query.Finite);
            EXPECT_EQ(query.ReadStartToken, "start");
            return TOrderedSourcePartitionInfo{
                .ConsumerOffset = advanced.IsSet() ? 2 : 0,
                .EndOffset = confirmEnd.IsSet() ? 2 : 1,
                .ReadStartToken = "start",
            };
        });
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce(Return(MakeBatch(/*from*/ 0, /*count*/ 2)));
    EXPECT_CALL(*Connector_, AdvanceConsumer(3, 2))
        .WillOnce([advanced] (int, i64 target) {
            advanced.Set();
            return target;
        });
    StartServer();
    Run([&] {
        InitSource();
        WaitForBacklog();
        auto batches = Read();
        ASSERT_EQ(batches.size(), 2u);
        for (const auto& batch : batches) {
            Source_->MarkPublished(batch.Cookie);
            Source_->MarkPersisted(batch.Cookie);
        }
        Sync();
        Source_->Commit();
        WaitFor(advanced.ToFuture())
            .ThrowOnError();
        WaitForUpdateCycle();
        auto inflight = Source_->BuildInflight();
        EXPECT_EQ(inflight->InflightMetrics->Count, 0);
        EXPECT_FALSE(inflight->Empty);

        confirmEnd.Set();
        WaitUntil([&] {
            return Source_->BuildInflight()->Empty;
        });
    });
}

TEST_F(TCompanionOrderedSourceTest, DelayedDescriptionDatesIdleAtRequestStart)
{
    Spec_->Parameters->AddChild("update_info_period", ConvertToNode(50));
    auto started = NewPromise<TInstant>();
    auto release = NewPromise<void>();
    auto backlog = NewPromise<void>();
    EXPECT_CALL(*Connector_, DescribePartition(_))
        .WillOnce(Return(TOrderedSourcePartitionInfo{.EndOffset = 0}))
        .WillOnce([started, release] (const auto&) {
            started.Set(TInstant::Now());
            WaitFor(release.ToFuture())
                .ThrowOnError();
            return TOrderedSourcePartitionInfo{.EndOffset = 0};
        })
        .WillRepeatedly([backlog] (const auto&) {
            WaitFor(backlog.ToFuture())
                .ThrowOnError();
            return TOrderedSourcePartitionInfo{.EndOffset = 1};
        });
    StartServer();
    Run([&] {
        auto before = TInstant::Now();
        InitSource();
        auto entered = WaitFor(started.ToFuture())
            .ValueOrThrow();
        EXPECT_FALSE(Source_->BuildInflight()->InflightMetrics->LastIdleTimestamp);
        WaitUntil([&] {
            return TInstant::Now().Seconds() > entered.Seconds();
        });
        release.Set();
        WaitUntil([&] {
            return Source_->BuildInflight()->InflightMetrics->LastIdleTimestamp.has_value();
        });
        auto idle = *Source_->BuildInflight()->InflightMetrics->LastIdleTimestamp;
        EXPECT_GE(idle, TSystemTimestamp(before.Seconds()));
        EXPECT_LE(idle, TSystemTimestamp(entered.Seconds()));
        backlog.Set();
        WaitForBacklog();
        EXPECT_FALSE(Source_->BuildInflight()->InflightMetrics->LastIdleTimestamp);
    });
}

TEST_F(TCompanionOrderedSourceTest, ObservesUnavailabilityAcrossTimeoutsAndClearsOnRecovery)
{
    Spec_->Parameters->AddChild("update_info_period", ConvertToNode(50));
    auto retry = NewPromise<void>();
    auto recover = NewPromise<void>();
    auto timeOut = [] (const auto&) {
        WaitFor(NewPromise<void>().ToFuture())
            .ThrowOnError();
        return TOrderedSourcePartitionInfo{};
    };
    EXPECT_CALL(*Connector_, DescribePartition(_))
        .WillOnce(timeOut)
        .WillOnce(timeOut)
        .WillRepeatedly([retry, recover] (const auto&) {
            retry.TrySet();
            if (!recover.IsSet()) {
                WaitFor(NewPromise<void>().ToFuture())
                    .ThrowOnError();
            }
            return TOrderedSourcePartitionInfo{.EndOffset = 1};
        });
    StartServer(TDuration::MilliSeconds(300));
    Run([&] {
        InitSource();
        EXPECT_FALSE(Source_->BuildInflight()->InflightMetrics->UnavailableTimestamp);
        WaitUntil([&] {
            return !Status_->GetStatus().Errors.empty();
        });
        EXPECT_TRUE(Status_->GetStatus().Errors.begin()->second.FindMatching(NYT::EErrorCode::Timeout));
        WaitUntil([&] {
            return Source_->BuildInflight()->InflightMetrics->UnavailableTimestamp.has_value();
        });
        auto timestamp = Source_->BuildInflight()->InflightMetrics->UnavailableTimestamp;
        WaitFor(retry.ToFuture())
            .ThrowOnError();
        WaitUntil([&] {
            return TInstant::Now().Seconds() > timestamp->Underlying();
        });
        auto refreshed = timestamp;
        Source_->RefreshUnavailableTimestamp(&refreshed);
        EXPECT_GT(refreshed, timestamp);
        recover.Set();
        WaitForBacklog();
        Source_->RefreshUnavailableTimestamp(&refreshed);
        EXPECT_FALSE(refreshed);
    });
}

TEST_F(TCompanionOrderedSourceTest, EmptyReadAndHeartbeatDoNotConfirmIdle)
{
    EXPECT_CALL(*Connector_, DescribePartition(_)).WillRepeatedly(Return(TOrderedSourcePartitionInfo{}));
    auto heartbeat = MakeBatch(/*from*/ 0, /*count*/ 1);
    heartbeat.Schema.Reset();
    heartbeat.Records.front().Payload.reset();
    heartbeat.Records.front().EventWatermark = TSystemTimestamp(98);
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce(Return(TOrderedSourceReadBatch{}))
        .WillOnce(Return(heartbeat));
    StartServer();
    Run([&] {
        InitSource();
        Settings_->BatchDuration = TDuration::MilliSeconds(50);
        WaitUntil([&] {
            EXPECT_TRUE(Read().empty());
            auto metrics = Source_->BuildInflight()->InflightMetrics;
            EXPECT_FALSE(metrics->LastIdleTimestamp);
            EXPECT_FALSE(metrics->IdleDuration);
            return Source_->GetReadEventWatermark().has_value();
        });
    });
}

TEST_F(TCompanionOrderedSourceTest, RetainsReadAcrossBatchDeadline)
{
    auto entered = NewPromise<void>();
    auto release = NewPromise<void>();
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce([entered, release] (const auto&) {
            entered.Set();
            WaitFor(release.ToFuture())
                .ThrowOnError();
            return MakeBatch(/*from*/ 0, /*count*/ 1);
        });
    StartServer();
    Run([&] {
        InitSource();
        WaitForBacklog();
        Settings_->BatchDuration = TDuration::MilliSeconds(20);
        EXPECT_TRUE(Read().empty());
        WaitFor(entered.ToFuture())
            .ThrowOnError();
        EXPECT_TRUE(Read().empty());
        release.Set();
        Settings_->BatchDuration = TDuration::Seconds(2);
        EXPECT_EQ(Read().size(), 1u);
    });
}

TEST_F(TCompanionOrderedSourceTest, DiscardsReadOvertakenByConsumerAdvance)
{
    Spec_->Parameters->AddChild("update_info_period", ConvertToNode(50));
    auto reading = NewPromise<void>();
    EXPECT_CALL(*Connector_, DescribePartition(_))
        .WillRepeatedly([this, reading] (const auto&) {
            ++DescriptionCount_;
            return TOrderedSourcePartitionInfo{.ConsumerOffset = reading.IsSet() ? 1 : 0, .EndOffset = 2};
        });
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce([this, reading] (const TOrderedSourceReadRequest& request) {
            EXPECT_EQ(request.FromOffset, 0);
            reading.Set();
            WaitForUpdateCycle();
            return MakeBatch(/*from*/ 0, /*count*/ 1);
        })
        .WillOnce([] (const TOrderedSourceReadRequest& request) {
            EXPECT_EQ(request.FromOffset, 1);
            return MakeBatch(/*from*/ 1, /*count*/ 1);
        });
    StartServer();
    Run([&] {
        InitSource();
        WaitForBacklog();
        Settings_->BatchDuration = TDuration::Seconds(5);
        EXPECT_TRUE(Read().empty());
        auto batch = Read();
        ASSERT_EQ(batch.size(), 1u);
        EXPECT_EQ(GetColumnValue<i64>(batch.front().Messages.at(0), "value"), 1);
    });
}

TEST_F(TCompanionOrderedSourceTest, DrainsOnlyPublishedOffsetsAfterRestart)
{
    EXPECT_CALL(*Connector_, DescribePartition(_))
        .WillOnce(Return(TOrderedSourcePartitionInfo{.EndOffset = 1}))
        .WillRepeatedly(Return(TOrderedSourcePartitionInfo{.EndOffset = 2}));
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce(Return(MakeBatch(/*from*/ 0, /*count*/ 1)))
        .WillOnce([] (const TOrderedSourceReadRequest& request) {
            EXPECT_EQ(request.FromOffset, 0);
            EXPECT_EQ(request.UntilOffsetExclusive, 1);
            return MakeBatch(/*from*/ 0, /*count*/ 1);
        });
    StartServer();
    Run([&] {
        InitSource();
        WaitForBacklog();
        auto original = Read();
        ASSERT_EQ(original.size(), 1u);
        CommitWithFirstBatchPending(original);

        RestoreSource(/*stable*/ false, /*draining*/ true);
        WaitForBacklog(2);
        auto replay = Read();
        ASSERT_EQ(replay.size(), 1u);
        const auto& message = replay.front().Messages.at(0);
        EXPECT_EQ(GetColumnValue<i64>(message, "value"), 0);
        EXPECT_EQ(message->MessageId, original.front().Messages.at(0)->MessageId);
        EXPECT_TRUE(Read().empty());
    });
}

TEST_F(TCompanionOrderedSourceTest, CancelsPendingReadOnLimitChangeAndTermination)
{
    auto entered = NewPromise<void>();
    auto canceled = NewPromise<void>();
    auto blockedRead = [] (TPromise<void> entered, TPromise<void> canceled) {
        return [entered, canceled] (const auto&) -> TOrderedSourceReadBatch {
            entered.Set();
            try {
                WaitFor(NewPromise<void>().ToFuture())
                    .ThrowOnError();
            } catch (const TFiberCanceledException&) {
                canceled.Set();
                throw;
            }
            return {};
        };
    };
    auto restarted = NewPromise<void>();
    auto terminated = NewPromise<void>();
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce(blockedRead(entered, canceled))
        .WillOnce(blockedRead(restarted, terminated));
    // RPC expiry must not satisfy the cancellation checks within Run's timeout.
    StartServer(TDuration::Minutes(1));
    Run([&] {
        InitSource();
        WaitForBacklog();
        Settings_->BatchDuration = TDuration::Zero();
        EXPECT_TRUE(Read().empty());
        WaitFor(entered.ToFuture())
            .ThrowOnError();
        EXPECT_FALSE(canceled.IsSet());
        Settings_->MaxRowsPerBatch = TSize(1);
        EXPECT_TRUE(Read().empty());
        WaitFor(canceled.ToFuture())
            .ThrowOnError();
        WaitFor(restarted.ToFuture())
            .ThrowOnError();
        EXPECT_FALSE(terminated.IsSet());
        Source_->Terminate();
        WaitFor(terminated.ToFuture())
            .ThrowOnError();
        Source_.Reset();
    });
}

TEST_F(TCompanionOrderedSourceTest, LimitsDecodedBytesAndResumesAtFirstUnconsumedOffset)
{
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce([] (const TOrderedSourceReadRequest& request) {
            EXPECT_EQ(request.MaxRows, 3);
            EXPECT_EQ(request.MaxBytes, sizeof(TMessage));
            return MakeBatch(/*from*/ 0, /*count*/ 2);
        })
        .WillOnce([] (const TOrderedSourceReadRequest& request) {
            EXPECT_EQ(request.FromOffset, 1);
            return MakeBatch(/*from*/ 1, /*count*/ 1);
        });
    StartServer();
    Run([&] {
        InitSource();
        WaitForBacklog();
        Settings_->MaxRowsPerBatch = TSize(3);
        Settings_->MaxBytesPerBatch = TSize(sizeof(TMessage));
        auto first = Read();
        ASSERT_EQ(first.size(), 1u);
        auto second = Read();
        ASSERT_EQ(second.size(), 1u);
        EXPECT_EQ(first[0].Messages[0]->PayloadSchema, second[0].Messages[0]->PayloadSchema);
        EXPECT_EQ(GetColumnValue<i64>(second[0].Messages[0], "value"), 1);
    });
}

TEST_F(TCompanionOrderedSourceTest, RejectsInvalidRepliesWithoutAdvancingReadPosition)
{
    auto invalidTime = MakeBatch(/*from*/ 0, /*count*/ 2);
    invalidTime.Records.back().EventTimestamp = ZeroSystemTimestamp;
    auto missingSchema = MakeBatch(/*from*/ 0, /*count*/ 2);
    missingSchema.Schema.Reset();
    auto invalidPayload = MakeBatch(/*from*/ 0, /*count*/ 2);
    invalidPayload.Records.back().Payload = TPayload();
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce(Return(invalidTime))
        .WillOnce(Return(missingSchema))
        .WillOnce(Return(invalidPayload))
        .WillOnce([] (const TOrderedSourceReadRequest& request) {
            EXPECT_EQ(request.FromOffset, 0);
            return MakeBatch(/*from*/ 0, /*count*/ 2);
        });
    StartServer();
    Run([&] {
        InitSource();
        WaitForBacklog();
        EXPECT_TRUE(Read().empty());
        ASSERT_FALSE(Status_->GetStatus().Errors.empty());
        std::vector<ISource::TMessageBatch> result;
        WaitUntil([&] {
            result = Read();
            return !result.empty();
        });
        EXPECT_EQ(result.size(), 2u);
        EXPECT_TRUE(Status_->GetStatus().Errors.empty());
    });
}

TEST_F(TCompanionOrderedSourceTest, ChecksReplayStabilityOnEveryRead)
{
    EXPECT_CALL(*Connector_, IsReplayStable())
        .WillOnce(Return(true))
        .WillOnce(Return(false))
        .WillRepeatedly(Return(true));
    EXPECT_CALL(*Connector_, Read(_)).Times(2).WillRepeatedly(Return(MakeBatch(/*from*/ 0, /*count*/ 1)));
    StartServer();
    Run([&] {
        InitSource(/*stable*/ true);
        WaitForBacklog();
        EXPECT_TRUE(Read().empty());
        auto errors = Status_->GetStatus().Errors;
        ASSERT_EQ(errors.size(), 1u);
        EXPECT_THAT(ToString(errors.begin()->second), testing::HasSubstr("stable replay"));
        WaitUntil([&] {
            return !Read().empty();
        });
        EXPECT_TRUE(Status_->GetStatus().Errors.empty());
    });
}

TEST_F(TCompanionOrderedSourceTest, WaitsForValidStableDescriptionBeforeReading)
{
    Spec_->Parameters->AddChild("update_info_period", ConvertToNode(50));
    auto ready = NewPromise<void>();
    auto release = NewPromise<void>();
    EXPECT_CALL(*Connector_, IsReplayStable())
        .WillOnce(Return(false))
        .WillRepeatedly(Return(true));
    EXPECT_CALL(*Connector_, DescribePartition(_))
        .WillOnce(Return(TOrderedSourcePartitionInfo{.ConsumerOffset = 10, .EndOffset = 15}))
        .WillOnce(Return(TOrderedSourcePartitionInfo{.AvailableFrom = 20, .EndOffset = 15}))
        .WillRepeatedly([ready, release] (const auto&) {
            ready.TrySet();
            WaitFor(release.ToFuture())
                .ThrowOnError();
            return TOrderedSourcePartitionInfo{.EndOffset = 1};
        });
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce([release] (const TOrderedSourceReadRequest& request) {
            EXPECT_TRUE(release.IsSet());
            EXPECT_EQ(request.FromOffset, 0);
            return MakeBatch(/*from*/ 0, /*count*/ 1);
        });
    StartServer();
    Run([&] {
        InitSource(/*stable*/ true);
        WaitFor(ready.ToFuture())
            .ThrowOnError();
        EXPECT_FALSE(Status_->GetStatus().Errors.empty());
        EXPECT_EQ(Source_->BuildInflight()->InflightMetrics->Count, 0);
        Settings_->BatchDuration = TDuration::MilliSeconds(50);
        EXPECT_TRUE(Read().empty());
        release.Set();
        WaitForBacklog();
        Settings_->BatchDuration = TDuration::Seconds(2);
        EXPECT_EQ(Read().size(), 1u);
        EXPECT_TRUE(Status_->GetStatus().Errors.empty());
    });
}

TEST_F(TCompanionOrderedSourceTest, ReplaysWholeGroupWithLiveReadsDisabled)
{
    EXPECT_CALL(*Connector_, IsReplayStable()).WillRepeatedly(Return(true));
    EXPECT_CALL(*Connector_, DescribePartition(_))
        .WillOnce(Return(TOrderedSourcePartitionInfo{.EndOffset = 2}))
        .WillOnce(Return(TOrderedSourcePartitionInfo{.EndOffset = 3}));
    auto entered = NewPromise<void>();
    auto release = NewPromise<void>();
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce(Return(MakeBatch(/*from*/ 0, /*count*/ 2)))
        .WillOnce([entered, release] (const TOrderedSourceReadRequest& request) {
            EXPECT_EQ(request.FromOffset, 0);
            EXPECT_EQ(request.UntilOffsetExclusive, 2);
            entered.Set();
            WaitFor(release.ToFuture())
                .ThrowOnError();
            return MakeBatch(/*from*/ 0, /*count*/ 1);
        })
        .WillOnce([] (const TOrderedSourceReadRequest& request) {
            EXPECT_EQ(request.FromOffset, 1);
            EXPECT_EQ(request.UntilOffsetExclusive, 2);
            return MakeBatch(/*from*/ 1, /*count*/ 1);
        });
    StartServer();
    Run([&] {
        InitSource(/*stable*/ true);
        WaitForBacklog();
        auto original = Read();
        ASSERT_EQ(original.size(), 2u);
        CommitWithFirstBatchPending(original);
        RestoreSource(/*stable*/ true);
        // The extra row signals that the new worker has received its first description.
        WaitForBacklog(3);
        Settings_->MaxRowsPerBatch = TSize(0);
        Settings_->MaxBytesPerBatch = TSize(0);
        Settings_->BatchDuration = TDuration::MilliSeconds(20);
        EXPECT_TRUE(Read().empty());
        WaitFor(entered.ToFuture())
            .ThrowOnError();
        release.Set();
        Settings_->BatchDuration = TDuration::Seconds(2);
        auto replay = Read();
        ASSERT_EQ(replay.size(), original.size());
        for (int index = 0; index < std::ssize(replay); ++index) {
            EXPECT_EQ(replay[index].Messages[0]->MessageId, original[index].Messages[0]->MessageId);
        }
        EXPECT_TRUE(Read().empty());
    });
}

TEST_F(TCompanionOrderedSourceTest, UsesLeadingGapAsTrimWithoutAnotherDescription)
{
    EXPECT_CALL(*Connector_, IsReplayStable()).WillRepeatedly(Return(true));
    EXPECT_CALL(*Connector_, DescribePartition(_))
        .WillOnce(Return(TOrderedSourcePartitionInfo{.EndOffset = 3}))
        .WillOnce(Return(TOrderedSourcePartitionInfo{.EndOffset = 4}));
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce(Return(MakeBatch(/*from*/ 0, /*count*/ 3)))
        .WillOnce(Return(MakeBatch(/*from*/ 0, /*count*/ 1)))
        .WillOnce([] (const TOrderedSourceReadRequest& request) {
            EXPECT_EQ(request.FromOffset, 1);
            EXPECT_EQ(request.UntilOffsetExclusive, 3);
            EXPECT_EQ(request.MaxRows, 1);
            return MakeBatch(/*from*/ 2, /*count*/ 1);
        });
    StartServer();
    Run([&] {
        InitSource(/*stable*/ true);
        WaitForBacklog();
        auto original = Read();
        ASSERT_EQ(original.size(), 3u);
        CommitWithFirstBatchPending(original);
        RestoreSource(/*stable*/ true);
        WaitForBacklog(4);
        Settings_->MaxRowsPerBatch = TSize(1);
        auto replay = Read();
        ASSERT_EQ(replay.size(), 1u);
        EXPECT_EQ(replay[0].Messages[0]->MessageId, original[2].Messages[0]->MessageId);
    });
}

TEST_F(TCompanionOrderedSourceTest, FiniteReplayChecksTrimWithCurrentInstanceToken)
{
    Spec_->Parameters->AddChild("finite", ConvertToNode(true));
    EXPECT_CALL(*Connector_, IsReplayStable()).WillRepeatedly(Return(true));
    EXPECT_CALL(*Connector_, DescribePartition(_))
        .WillOnce([] (const TOrderedSourcePartitionQuery& query) {
            EXPECT_TRUE(query.Finite);
            EXPECT_FALSE(query.ReadStartToken);
            return TOrderedSourcePartitionInfo{.EndOffset = 1, .ReadStartToken = "first"};
        })
        .WillOnce([] (const TOrderedSourcePartitionQuery& query) {
            EXPECT_TRUE(query.Finite);
            EXPECT_FALSE(query.ReadStartToken);
            return TOrderedSourcePartitionInfo{.EndOffset = 3, .ReadStartToken = "second"};
        })
        .WillOnce([] (const TOrderedSourcePartitionQuery& query) {
            EXPECT_TRUE(query.Finite);
            EXPECT_EQ(query.ReadStartToken, "second");
            return TOrderedSourcePartitionInfo{.AvailableFrom = 2, .EndOffset = 3, .ReadStartToken = "second"};
        });
    EXPECT_CALL(*Connector_, Read(_))
        .WillOnce([] (const TOrderedSourceReadRequest& request) {
            // Like an in-process queue, a finite source can observe arrivals after the description.
            EXPECT_FALSE(request.UntilOffsetExclusive);
            return MakeBatch(/*from*/ 0, /*count*/ 2);
        })
        .WillOnce([] (const TOrderedSourceReadRequest& request) {
            EXPECT_EQ(request.UntilOffsetExclusive, 2);
            return TOrderedSourceReadBatch{};
        });
    StartServer();
    Run([&] {
        InitSource(/*stable*/ true);
        WaitForBacklog();
        auto original = Read();
        ASSERT_EQ(original.size(), 2u);
        CommitWithFirstBatchPending(original);
        RestoreSource(/*stable*/ true);
        WaitForBacklog(3);
        EXPECT_TRUE(Read().empty());
        EXPECT_EQ(Source_->BuildInflight()->InflightMetrics->ReadyCount, 1);
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanion
