#include <yt/yt/flow/library/cpp/computation/swift_map_computation.h>
#include <yt/yt/flow/library/cpp/computation/transform_computation.h>

#include <yt/yt/flow/library/cpp/common/distributing_tracker.h>
#include <yt/yt/flow/library/cpp/common/partition_buffer_state.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/server.h>

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/api/rowset.h>

#include <yt/yt/client/hedging/unittests/mock/cache.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/unittests/mock/client.h>
#include <yt/yt/client/unittests/mock/timestamp_provider.h>
#include <yt/yt/client/unittests/mock/transaction.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/server.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>

#include <util/generic/scope.h>

#include <array>
#include <optional>

namespace NYT::NFlow {
namespace {

using namespace NApi;
using namespace NConcurrency;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NYTree;
using namespace NYson;
using namespace testing;

const TStreamId InputStreamId("input");
const TStreamId TimerStreamId("timer");

constexpr i64 RepairQuotaAmount = 9876543;

class TRepairQuotaThrottler
    : public IReconfigurableThroughputThrottler
{
public:
    TPromise<void> Quota = NewPromise<void>();
    int Requests = 0;

    TFuture<void> Throttle(i64 amount) override
    {
        if (amount == RepairQuotaAmount) {
            ++Requests;
            return Quota.ToFuture();
        }
        return OKFuture;
    }

    bool TryAcquire(i64) override
    {
        return true;
    }

    i64 TryAcquireAvailable(i64 amount) override
    {
        return amount;
    }

    void Acquire(i64) override
    { }

    void Release(i64) override
    { }

    bool IsOverdraft() override
    {
        return false;
    }

    i64 GetQueueTotalAmount() const override
    {
        return 0;
    }

    TDuration GetEstimatedOverdraftDuration() const override
    {
        return TDuration::Zero();
    }

    i64 GetAvailable() const override
    {
        return 0;
    }

    void Reconfigure(TThroughputThrottlerConfigPtr) override
    { }

    void SetLimit(std::optional<double>) override
    { }

    std::optional<double> GetLimit() const override
    {
        return std::nullopt;
    }

    TDuration GetPeriod() const override
    {
        return TDuration::Zero();
    }

    TFuture<void> GetAvailableFuture() override
    {
        return OKFuture;
    }

    TThroughputThrottlerConfigPtr GetConfig() const override
    {
        return New<TThroughputThrottlerConfig>();
    }
};

DEFINE_ENUM(ECommitOutcome,
    (Success)
    (Failure)
    (Uncertain)
);

struct TCaptureProbe
{
    ECommitOutcome Outcome = ECommitOutcome::Success;
    EProgressMode ProgressMode = EProgressMode::Traverse;
    bool Captured = false;
    bool PrematureAcknowledgement = false;
    int Acknowledged = 0;
    int CaptureAttempts = 0;
    ui64 FailureTimestamp = 0;
    TTimestamp LastCommittedStartTimestamp = TTimestamp(0);
    TTimestamp LastCommitTimestamp = TTimestamp(0);
    bool Replay = false;
    int RepairedMessageCount = 1;
    std::optional<int> AvailableRepairedMessageCount;
    std::optional<i64> RepairRowLimit;
    i64 MaxRowsPerBatch = 1'000;
    i64 MaxBytesPerBatch = 32_MB;
    bool Draining = false;
    bool CaptureReplay = false;
    bool MixedBatch = false;
    bool RedeliveryFails = false;
    int Deduplicated = 0;
    std::vector<size_t> ProcessedBatchSizes;
    bool Replayed = false;
    int ReplayAttempts = 0;
    int DedupLookups = 0;
    TError RepairReadError;
    bool InvalidRepairPayload = false;
    int RepairReadAttempts = 0;
    std::optional<int> RepairReadAttemptsBeforeFirstInputBatch;
    bool BlockRepair = false;
    bool BlockQuota = false;
    TPromise<TSelectRowsResult> RepairResponse = NewPromise<TSelectRowsResult>();
    TIntrusivePtr<TRepairQuotaThrottler> RepairQuota;
    int OrdinaryProcessed = 0;
    int TimersProcessed = 0;
    int Epochs = 0;
    std::optional<TDuration> EmptyBatchBackoff;
    std::optional<TDuration> RunTimeout;
    TDuration RepairReadDelay;
    bool CancelPendingRepair = false;
    TPromise<void> RepairReadStarted = NewPromise<void>();
    TPromise<void> EmptyEpochCommitted = NewPromise<void>();
};

IUnversionedRowsetPtr MakeRepairRows(TStringBuf kind, bool present = true, bool validPayload = true, int count = 1)
{
    TPayloadBuilder payloadBuilder(New<TTableSchema>(std::vector{TColumnSchema("key", EValueType::Uint64)}));
    payloadBuilder.Set(ui64(validPayload ? 7 : 8), 0);
    auto payload = ToProto<TProtobufString>(payloadBuilder.Finish());
    std::vector<TColumnSchema> columns;
    TUnversionedRowsBuilder builder;
    if (kind == "failed") {
        columns = {
            TColumnSchema("replay_status", EValueType::String),
            TColumnSchema("replay_action", EValueType::String),
            TColumnSchema("repair_payload", EValueType::String),
            TColumnSchema("replay_attempts", EValueType::Uint64),
        };
        for (int index = 0; index < count; ++index) {
            builder.AddRow(TAnnotatedValue("Queued", 0), TAnnotatedValue("Repair", 1), TAnnotatedValue(payload, 2), TAnnotatedValue(ui64(0), 3));
        }
    } else if (kind == "request") {
        columns = {
            TColumnSchema("payload", EValueType::String),
            TColumnSchema("stream_spec_id", EValueType::Int64),
            TColumnSchema("event_timestamp", EValueType::Uint64),
        };
        for (int index = 0; index < count; ++index) {
            builder.AddRow(TAnnotatedValue(payload, 0), TAnnotatedValue(i64(1), 1), TAnnotatedValue(ui64(1), 2));
        }
    } else {
        columns = {
            TColumnSchema("computation_id", EValueType::String),
            TColumnSchema("key", EValueType::Any),
            TColumnSchema("stream_id", EValueType::String),
            TColumnSchema("message_id", EValueType::String),
            TColumnSchema("payload", EValueType::String),
            TColumnSchema("stream_spec_id", EValueType::Int64),
            TColumnSchema("event_timestamp", EValueType::Uint64),
        };
        auto key = ConvertToYsonString(MakeKey(ui64(7)).Underlying());
        for (int index = 0; index < count; ++index) {
            auto messageId = index == 0 ? std::string("failed-input") : "failed-input-" + std::to_string(index);
            builder.AddRow(TAnnotatedValue("capture", 0), TAnnotatedValue(key, 1), TAnnotatedValue("input", 2), TAnnotatedValue(messageId, 3), TAnnotatedValue(payload, 4), TAnnotatedValue(i64(1), 5), TAnnotatedValue(ui64(1), 6));
        }
    }
    return CreateRowset(New<TTableSchema>(std::move(columns)), present ? builder.Build() : MakeSharedRange(std::vector<TUnversionedRow>{}));
}

class TCaptureRunContext
    : public IComputationRunContext
{
public:
    TCaptureRunContext(TCaptureProbe* probe, TTableSchemaPtr schema)
        : Probe_(probe)
        , Schema_(std::move(schema))
    { }

    TFuture<std::vector<TInputMessageConstPtr>> GetNextBatch(const THashSet<TStreamId>&) override
    {
        if (!Probe_->RepairReadAttemptsBeforeFirstInputBatch) {
            Probe_->RepairReadAttemptsBeforeFirstInputBatch = Probe_->RepairReadAttempts;
        }
        if (Probe_->Replay) {
            if (Probe_->Draining) {
                return MakeFuture<std::vector<TInputMessageConstPtr>>(TError("Finished draining test"));
            }
            if (Probe_->Replayed) {
                return MakeFuture<std::vector<TInputMessageConstPtr>>(TError("Finished replay test"));
            }
            if (Probe_->BlockRepair && Read_) {
                return MakeFuture(std::vector<TInputMessageConstPtr>{});
            }
            if (!Probe_->BlockRepair && (!Probe_->MixedBatch || Probe_->RepairReadAttempts == 0)) {
                return MakeFuture(std::vector<TInputMessageConstPtr>{});
            }
            Read_ = true;
            std::vector<TInputMessageConstPtr> messages;
            for (const auto* id : {"ordinary-input", "failed-input"}) {
                if (Probe_->BlockRepair && std::string_view(id) == "failed-input") {
                    continue;
                }
                TMessageBuilder builder(InputStreamId, Schema_);
                builder.Payload().Set(ui64(7), 0);
                builder.SetMessageId(TMessageId(id));
                builder.SetSystemTimestamp(TSystemTimestamp(1));
                builder.SetAlignmentTimestamp(TSystemTimestamp(1));
                builder.SetEventTimestamp(TSystemTimestamp(1));
                messages.push_back(New<TInputMessage>(builder.Finish(), MakeKey(ui64(7))));
            }
            return MakeFuture(std::move(messages));
        }
        if (Read_) {
            return MakeFuture<std::vector<TInputMessageConstPtr>>(TError("Finished capture test"));
        }
        Read_ = true;
        TMessageBuilder builder(InputStreamId, Schema_);
        builder.SetMessageId(TMessageId("failed-input"));
        builder.SetSystemTimestamp(TSystemTimestamp(1));
        builder.SetAlignmentTimestamp(TSystemTimestamp(1));
        builder.SetEventTimestamp(TSystemTimestamp(1));
        return MakeFuture(std::vector<TInputMessageConstPtr>{New<TInputMessage>(builder.Finish(), MakeKey(ui64(1)))});
    }

    TFuture<THashMap<TStreamId, TInflightMetricsPtr>> GetInputInflightMetrics() override
    {
        auto metrics = New<TInflightMetrics>();
        metrics->Count = 1;
        return MakeFuture(THashMap<TStreamId, TInflightMetricsPtr>{{InputStreamId, metrics}});
    }

    void MarkPersisted(std::span<const TMessageId> messages) override
    {
        Probe_->Acknowledged += std::ssize(messages);
        Probe_->PrematureAcknowledgement |= !Probe_->BlockRepair && !messages.empty() && !(Probe_->Captured || Probe_->Replayed);
        if (Probe_->MixedBatch && !messages.empty()) {
            if (Probe_->RedeliveryFails) {
                EXPECT_THAT(messages, ElementsAre(TMessageId("ordinary-input"), TMessageId("failed-input")));
            } else {
                EXPECT_THAT(messages, ElementsAre(TMessageId("ordinary-input")));
            }
        }
    }

    void MarkDeduplicated(std::span<const TMessageId> messages) override
    {
        Probe_->Deduplicated += std::ssize(messages);
        if (Probe_->MixedBatch && !messages.empty()) {
            ASSERT_EQ(messages.size(), 1u);
            EXPECT_EQ(messages.front(), TMessageId("failed-input"));
        }
    }

    void RegisterOutputMessages(std::span<const TOutputMessageConstPtr>, std::span<TDistributingTracker> trackers) override
    {
        // Keep a downstream destination unacknowledged throughout the test.
        for (auto& tracker : trackers) {
            PendingDeliveries_.push_back(tracker.AddDestination());
        }
    }

    void Commit() override
    {
        if (Probe_->CancelPendingRepair && Probe_->Epochs > 0) {
            Probe_->EmptyEpochCommitted.TrySet();
        }
    }

    TSystemTimestamp GetInputOrderingKey() const override
    {
        return ZeroSystemTimestamp;
    }

private:
    TCaptureProbe* const Probe_;
    const TTableSchemaPtr Schema_;

    std::vector<TOnDistributedCallback> PendingDeliveries_;
    bool Read_ = false;
};

class TCaptureTransform
    : public TTransformComputation
{
public:
    using TTransformComputation::TTransformComputation;

    void DoProcess(IInputContextPtr input, IOutputCollectorPtr output) override
    {
        output->AddFailedMessage(input->GetMessages().at(0), TError("Invalid input"));
    }
};

class TCaptureSwiftMap
    : public TSwiftMapComputation
{
public:
    using TSwiftMapComputation::TSwiftMapComputation;

    void DoProcess(IInputContextPtr input, IOutputCollectorPtr output) override
    {
        output->AddFailedMessage(input->GetMessages().at(0), TError("Invalid input"));
    }
};

class TReplayTransform
    : public TTransformComputation
{
public:
    TReplayTransform(TComputationContextPtr context, TDynamicComputationContextPtr dynamicContext, TCaptureProbe* probe = nullptr)
        : TTransformComputation(std::move(context), std::move(dynamicContext))
        , Probe_(probe)
    { }

    void DoProcess(IInputContextPtr input, IOutputCollectorPtr output) override
    {
        THROW_ERROR_EXCEPTION_IF(++Probe_->Epochs > 100, "Too many replay test epochs");

        if (!input->GetMessages().empty()) {
            Probe_->ProcessedBatchSizes.push_back(input->GetMessages().size());
        }
        TTransformComputation::DoProcess(std::move(input), std::move(output));
    }

    void DoInit(IJobInitContextPtr context) override
    {
        context->InitClient<i64>(Count_, "count");
    }

    void DoProcessMessage(const TInputMessageConstPtr& message, IOutputCollectorPtr output) override
    {
        EXPECT_TRUE(message->MessageId.Underlying().starts_with("failed-input") || message->MessageId == TMessageId("ordinary-input"));
        EXPECT_EQ(message->EventTimestamp, TSystemTimestamp(1));
        EXPECT_NO_THROW(ValidateMessage(*message));
        EXPECT_EQ(message->SystemTimestamp, message->AlignmentTimestamp);
        if (Probe_->BlockRepair && message->MessageId == TMessageId("ordinary-input")) {
            ++Probe_->OrdinaryProcessed;
            EXPECT_FALSE(Probe_->RepairResponse.IsSet());
            output->AddTimer(TimerStreamId, TSystemTimestamp(1));
        }
        if (Probe_->RedeliveryFails && message->MessageId == TMessageId("failed-input") && message->SystemTimestamp == TSystemTimestamp(1)) {
            output->AddFailedMessage(message, TError("Original delivery failed"));
            return;
        }
        auto state = Count_.GetState(message->Key);
        ++*state;
        output->AddMessage(MakeOutputMessageBuilder().Finish());
    }

    void DoProcessTimer(const TInputTimerConstPtr&, IOutputCollectorPtr) override
    {
        ++Probe_->TimersProcessed;
        EXPECT_EQ(Probe_->OrdinaryProcessed, 1);
        EXPECT_EQ(Probe_->Acknowledged, 1);
        EXPECT_FALSE(Probe_->Replayed);
        if (Probe_->BlockQuota) {
            EXPECT_EQ(Probe_->RepairReadAttempts, 0);
            EXPECT_EQ(Probe_->RepairQuota->Requests, 1);
            Probe_->RepairQuota->Quota.Set();
        } else {
            EXPECT_EQ(Probe_->RepairReadAttempts, 1);
            Probe_->RepairResponse.Set(TSelectRowsResult{.Rowset = MakeRepairRows("select")});
        }
    }

private:
    TCaptureProbe* const Probe_;
    TMutableStateKeyClient<i64> Count_;
};

class TRecaptureTransform
    : public TReplayTransform
{
public:
    using TReplayTransform::TReplayTransform;

    void DoProcessMessage(const TInputMessageConstPtr& message, IOutputCollectorPtr output) override
    {
        // Capture preserves the state and output effects explicitly performed by the handler.
        TReplayTransform::DoProcessMessage(message, output);
        if (message->MessageId == TMessageId("failed-input")) {
            output->AddFailedMessage(message, TError("Repeated failure"));
            output->AddFailedMessage(message, TError("Duplicate capture"));
        }
    }
};

YT_FLOW_DEFINE_COMPUTATION(TCaptureTransform);
YT_FLOW_DEFINE_COMPUTATION(TCaptureSwiftMap);
YT_FLOW_DEFINE_COMPUTATION(TReplayTransform);
YT_FLOW_DEFINE_COMPUTATION(TRecaptureTransform);

TError RunCapture(TCaptureProbe* probe, bool swift, bool enabled = true)
{
    auto queue = New<TActionQueue>("CaptureTest");
    auto timestampProvider = New<NiceMock<TMockTimestampProvider>>();
    auto nextTimestamp = std::make_shared<ui64>(1ULL << 32);
    ON_CALL(*timestampProvider, GenerateTimestamps(_, _))
        .WillByDefault([nextTimestamp] (auto, auto) {
            return MakeFuture(TTimestamp((*nextTimestamp)++));
        });
    auto client = New<NiceMock<TMockClient>>();
    client->SetTimestampProvider(timestampProvider);
    auto timerSchema = New<TTableSchema>(std::vector{
        TColumnSchema("computation_id", EValueType::String),
        TColumnSchema("key", EValueType::Any),
        TColumnSchema("message_id", EValueType::String),
        TColumnSchema("stream_id", EValueType::String),
        TColumnSchema("system_timestamp", EValueType::Int64),
        TColumnSchema("event_timestamp", EValueType::Int64),
        TColumnSchema("trigger_timestamp", EValueType::Int64),
    });
    ON_CALL(*client, SelectRows(_, _))
        .WillByDefault([probe, timerSchema] (const std::string& query, const TSelectRowsOptions& options) {
            if (probe->Replay && query.find("repaired_messages") != std::string::npos) {
                ++probe->RepairReadAttempts;
                if (probe->CancelPendingRepair) {
                    probe->RepairReadStarted.TrySet();
                    return probe->RepairResponse.ToFuture().ToUncancelable();
                }
                if (probe->BlockRepair && !probe->BlockQuota) {
                    return probe->RepairResponse.ToFuture();
                }
                if (probe->RepairReadAttempts == 1 && !probe->RepairReadError.IsOK()) {
                    return MakeFuture<TSelectRowsResult>(probe->RepairReadError);
                }
                auto rows = MakeRepairRows("select", !probe->Replayed, !probe->InvalidRepairPayload, std::min<int>(probe->AvailableRepairedMessageCount.value_or(probe->RepairedMessageCount), *options.OutputRowLimit));
                return TDelayedExecutor::MakeDelayed(probe->RepairReadDelay)
                    .Apply(BIND([rows = std::move(rows)] {
                        return TSelectRowsResult{.Rowset = rows};
                    }));
            }
            return MakeFuture(TSelectRowsResult{
                .Rowset = CreateRowset(timerSchema, MakeSharedRange(std::vector<TUnversionedRow>{})),
            });
        });
    ON_CALL(*client, LookupRows(_, _, _, _))
        .WillByDefault([probe] (const auto& path, const auto& nameTable, const auto& keys, const auto&) {
            if (probe->Replay && path == "//pipeline/input_messages") {
                ++probe->DedupLookups;
                EXPECT_TRUE(probe->MixedBatch || probe->BlockRepair);
                EXPECT_EQ(keys.Size(), probe->BlockRepair ? 1u : 2u);
                const auto messageIdColumn = nameTable->GetIdOrThrow("message_id");
                auto buffer = New<TRowBuffer>();
                std::vector<TUnversionedRow> rows;
                for (const auto& key : keys) {
                    const auto id = FromUnversionedValue<std::string>(key[messageIdColumn]);
                    EXPECT_TRUE(id == "ordinary-input" || id == "failed-input");
                    rows.push_back(id == "failed-input" ? buffer->CaptureRow(key) : TUnversionedRow{});
                }
                return MakeFuture(TUnversionedLookupRowsResult{
                    .Rowset = CreateRowset(New<TTableSchema>(), MakeSharedRange(std::move(rows), buffer)),
                });
            }
            if (path == "//pipeline/states") {
                auto schema = New<TTableSchema>(std::vector{
                    TColumnSchema("computation_id", EValueType::String),
                    TColumnSchema("key", EValueType::Any),
                    TColumnSchema("name", EValueType::String),
                    TColumnSchema("state", EValueType::Any),
                    TColumnSchema("compressed", EValueType::String),
                    TColumnSchema("compressed_patch", EValueType::String),
                });
                return MakeFuture(TUnversionedLookupRowsResult{
                    .Rowset = CreateRowset(schema, MakeSharedRange(std::vector<TUnversionedRow>{})),
                });
            }
            if (path == "//pipeline/partition_transactions") {
                auto schema = New<TTableSchema>(std::vector{
                    TColumnSchema("last_transaction_start_timestamp", EValueType::Uint64),
                    TColumnSchema("$timestamp:last_transaction_start_timestamp", EValueType::Uint64),
                });
                auto buffer = New<TRowBuffer>();
                auto row = buffer->AllocateUnversioned(2);
                row[0] = MakeUnversionedUint64Value(probe->LastCommittedStartTimestamp.Underlying(), 0);
                row[1] = MakeUnversionedUint64Value(probe->LastCommitTimestamp.Underlying(), 1);
                return MakeFuture(TUnversionedLookupRowsResult{
                    .Rowset = CreateRowset(schema, MakeSharedRange(std::vector<TUnversionedRow>{row}, buffer)),
                });
            }
            return MakeFuture(TUnversionedLookupRowsResult{
                .Rowset = CreateRowset(New<TTableSchema>(), MakeSharedRange(std::vector<TUnversionedRow>(keys.Size()))),
            });
        });
    ON_CALL(*client, StartTransaction(_, _))
        .WillByDefault([probe, nextTimestamp] (auto, auto) {
            auto transaction = New<NiceMock<TMockTransaction>>();
            transaction->StartTimestamp = TTimestamp((*nextTimestamp)++);
            auto hasCapture = std::make_shared<bool>(false);
            auto replayWrites = std::make_shared<std::array<bool, 5>>();
            ON_CALL(*transaction, LookupRows(_, _, _, _))
                .WillByDefault([probe] (const auto& path, const auto&, const auto& keys, const auto&) {
                    if (probe->Replay && (path == "//pipeline/failed_messages" || path == "//pipeline/repaired_messages")) {
                        return MakeFuture(TUnversionedLookupRowsResult{
                            .Rowset = MakeRepairRows(path == "//pipeline/failed_messages" ? "failed" : "request", /*present*/ true, /*validPayload*/ true, keys.Size()),
                        });
                    }
                    return MakeFuture(TUnversionedLookupRowsResult{
                        .Rowset = CreateRowset(New<TTableSchema>(), MakeSharedRange(std::vector<TUnversionedRow>(keys.Size()))),
                    });
                });
            ON_CALL(*transaction, ModifyRows(_, _, _, _))
                .WillByDefault([probe, hasCapture, replayWrites] (const auto& path, const auto& nameTable, const auto& modifications, const auto&) {
                    if (probe->Replay) {
                        if (path == "//pipeline/failed_messages") {
                            (*replayWrites)[0] = true;
                            ASSERT_EQ(modifications.Size(), probe->RepairedMessageCount);
                            for (const auto& modification : modifications) {
                                const auto row = std::get<NRowModifications::TWriteRow>(modification).Row;
                                auto field = [&] (const char* name) {
                                    auto columnId = nameTable->GetIdOrThrow(name);
                                    for (const auto& value : row) {
                                        if (value.Id == columnId) {
                                            return value;
                                        }
                                    }
                                    YT_ABORT();
                                };
                                auto failed = probe->CaptureReplay && FromUnversionedValue<std::string>(field("message_id")) == "failed-input";
                                EXPECT_EQ(FromUnversionedValue<std::string>(field("replay_status")), failed ? "Failed" : "Repaired");
                                EXPECT_EQ(FromUnversionedValue<ui64>(field("replay_attempts")), 1u);
                                if (failed) {
                                    auto diagnostic = ConvertToNode(TYsonString(field("diagnostic").AsStringBuf()))->AsMap();
                                    EXPECT_EQ(diagnostic->GetChildValueOrThrow<TError>("error").GetMessage(), "Repeated failure");
                                }
                            }
                        } else if (path == "//pipeline/repaired_messages") {
                            (*replayWrites)[1] = true;
                            ASSERT_EQ(modifications.Size(), probe->RepairedMessageCount);
                            for (const auto& modification : modifications) {
                                EXPECT_TRUE(std::holds_alternative<NRowModifications::TDeleteRow>(modification));
                            }
                        } else if (path.find("output_messages") != std::string::npos) {
                            (*replayWrites)[2] = true;
                        } else if (path == "//pipeline/states") {
                            (*replayWrites)[3] = true;
                        } else if (path == "//pipeline/input_messages") {
                            (*replayWrites)[4] = true;
                            ASSERT_EQ(modifications.Size(), 1u);
                            const auto row = std::get<NRowModifications::TWriteRow>(modifications[0]).Row;
                            EXPECT_EQ(FromUnversionedValue<std::string>(row[nameTable->GetIdOrThrow("message_id")]), "ordinary-input");
                        }
                        return;
                    }
                    if (path != "//pipeline/failed_messages") {
                        return;
                    }
                    *hasCapture = true;
                    ASSERT_EQ(modifications.Size(), 1u);
                    const auto row = std::get<NRowModifications::TWriteRow>(modifications[0]).Row;
                    const auto columnId = nameTable->GetIdOrThrow("failed_at");
                    const auto streamSpecIdColumnId = nameTable->GetIdOrThrow("stream_spec_id");
                    const auto diagnosticColumnId = nameTable->GetIdOrThrow("diagnostic");
                    for (const auto& value : row) {
                        if (value.Id == columnId) {
                            probe->FailureTimestamp = value.Data.Uint64;
                        }
                        if (value.Id == streamSpecIdColumnId) {
                            EXPECT_EQ(value.Data.Int64, 1);
                        }
                        if (value.Id == diagnosticColumnId) {
                            auto diagnostic = ConvertToNode(TYsonString(value.AsStringBuf()))->AsMap();
                            EXPECT_EQ(diagnostic->GetChildValueOrThrow<std::string>("worker_id"), "capture-worker:9012");
                            EXPECT_EQ(diagnostic->GetChildValueOrThrow<std::string>("flow_core_target"), "capture-core-target");
                        }
                    }
                });
            ON_CALL(*transaction, Commit(_))
                .WillByDefault([probe, hasCapture, replayWrites, nextTimestamp, timestamp = transaction->StartTimestamp] (const auto&) {
                    if ((*replayWrites)[0]) {
                        ++probe->ReplayAttempts;
                        EXPECT_TRUE((*replayWrites)[1]);
                        EXPECT_TRUE((*replayWrites)[2]);
                        EXPECT_TRUE((*replayWrites)[3]);
                        EXPECT_EQ(probe->Acknowledged, probe->BlockRepair ? 1 : 0);
                        EXPECT_EQ(probe->DedupLookups, (probe->MixedBatch && !probe->RedeliveryFails) || probe->BlockRepair ? 1 : 0);
                        EXPECT_EQ((*replayWrites)[4], probe->MixedBatch && !probe->RedeliveryFails);
                        if (probe->Outcome == ECommitOutcome::Failure) {
                            return MakeFuture<TTransactionCommitResult>(TError(NYT::EErrorCode::Canceled, "Replay commit rejected"));
                        }
                        probe->Replayed = true;
                    }
                    if (*hasCapture) {
                        ++probe->CaptureAttempts;
                        EXPECT_EQ(probe->Acknowledged, 0);
                        if (probe->Outcome == ECommitOutcome::Failure) {
                            return MakeFuture<TTransactionCommitResult>(TError(NYT::EErrorCode::Canceled, "Capture commit rejected"));
                        }
                        probe->Captured = true;
                    }
                    probe->LastCommittedStartTimestamp = timestamp;
                    probe->LastCommitTimestamp = TTimestamp((*nextTimestamp)++);
                    if ((*hasCapture || (*replayWrites)[0]) && probe->Outcome == ECommitOutcome::Uncertain) {
                        return MakeFuture<TTransactionCommitResult>(TError(NYT::EErrorCode::Timeout, "Response lost after commit"));
                    }
                    return MakeFuture(TTransactionCommitResult{.PrimaryCommitTimestamp = probe->LastCommitTimestamp});
                });
            return MakeFuture<ITransactionPtr>(transaction);
        });
    auto clientsCache = New<NiceMock<NClient::NHedging::TMockClientsCache>>();
    ON_CALL(*clientsCache, GetClient(_)).WillByDefault(Return(client));
    auto spec = New<TComputationSpec>();
    spec->ComputationClassName = probe->CaptureReplay ? TypeName<TRecaptureTransform>() : probe->Replay ? TypeName<TReplayTransform>()
        : swift                                                                                         ? TypeName<TCaptureSwiftMap>()
                                                                                                        : TypeName<TCaptureTransform>();
    spec->InputStreamIds = {InputStreamId};
    spec->UseCompactInputMessages = false;
    spec->Parameters = ConvertTo<IMapNodePtr>(New<TPartitioningSpec>());
    if (probe->RedeliveryFails) {
        spec->Parameters->AddChild("processing_mode", ConvertToNode(EProcessingMode::AtLeastOnceConsistent));
    }
    if (probe->Replay) {
        spec->OutputStreamIds = {TStreamId("output")};
        spec->StreamsDependency[TStreamId("output")] = {InputStreamId};
        spec->GroupBySchema = New<TTableSchema>(std::vector{TColumnSchema("key", EValueType::Uint64)});
        if (probe->BlockRepair) {
            auto timerSpec = New<TTimerSpec>();
            timerSpec->TimeType = ETimeType::CurrentTime;
            spec->TimerStreams[TimerStreamId] = timerSpec;
            spec->StreamsDependency[TimerStreamId] = {InputStreamId};
            spec->StreamsDependency[TStreamId("output")].insert(TimerStreamId);
        }
    }
    auto context = New<TComputationContext>();
    context->ComputationSpec = spec;
    context->ProgressMode = probe->ProgressMode;
    context->ClockClusterTag = NObjectClient::TCellTag(17);
    context->FailureHandlerEnabled = enabled;
    context->FlowCoreTarget = TFlowCoreTarget("capture-core-target");
    context->ClientsCache = clientsCache;
    context->PipelinePath = NYPath::TRichYPath("//pipeline");
    context->PipelinePath.SetCluster("test");
    context->Partition = New<TPartition>();
    context->Partition->ComputationId = TComputationId("capture");
    context->Partition->State = EPartitionState::Executing;
    context->Partition->PartitionId = TPartitionId(TGuid::Create());
    context->Partition->LowerKey = MinKey();
    context->Partition->UpperKey = MaxKey();
    if (probe->Replay) {
        context->Partition->LowerKey = MakeKey(ui64(0));
        context->Partition->UpperKey = MakeKey(ui64(10));
    }
    context->Job = New<TJob>();
    context->Job->WorkerAddress = "capture-worker:9012";
    context->Job->JobId = TJobId(TGuid::Create());
    context->Job->Generation = TUniqueSeqNo(42);
    context->Job->PartitionId = context->Partition->PartitionId;
    context->Job->LeaseId = TLeaseId(TGuid::Create());
    context->SerializedInvoker = queue->GetInvoker();
    context->PoolInvoker = queue->GetInvoker();
    context->Logger = NLogging::TLogger("CaptureTest");
    context->StatusProfiler = CreateSyncStatusProfiler();
    context->LoadThroughputThrottler = New<TLoadThroughputThrottler>("CaptureTest", context->Logger, context->Profiler);
    if (probe->BlockQuota) {
        probe->RepairQuota = New<TRepairQuotaThrottler>();
        context->LoadThroughputThrottler = New<TLoadThroughputThrottler>(probe->RepairQuota, context->Logger, context->Profiler);
        auto config = New<TLoadThroughputThrottlerSpec>();
        config->Alpha = 0;
        context->LoadThroughputThrottler->Reconfigure(config);
        context->LoadThroughputThrottler->RegisterRows("capture:repaired_messages", {RepairQuotaAmount});
    }
    context->PartitionBufferState = CreateDetachedPartitionBufferState(probe->Replay
            ? TStreamLimitUsageStateMap{{TStreamId("output"), New<TStreamLimitUsageState>()}}
            : TStreamLimitUsageStateMap{});
    auto streamSpec = New<TStreamSpec>();
    streamSpec->Schema = probe->Replay
        ? New<TTableSchema>(std::vector{TColumnSchema("key", EValueType::Uint64)})
        : New<TTableSchema>();
    auto specs = THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>>{{InputStreamId, {{TStreamSpecId(1), streamSpec}}}};
    if (probe->Replay) {
        auto outputSpec = New<TStreamSpec>();
        outputSpec->Schema = New<TTableSchema>();
        specs[TStreamId("output")][TStreamSpecId(2)] = outputSpec;
    }
    context->ConverterCache = CreatePayloadConverterCache(nullptr);
    context->StreamSpecStorage = New<TComputationStreamSpecStorage>(New<TStreamSpecs>(specs), probe->Replay ? spec->GroupBySchema : New<TTableSchema>(), context->ConverterCache);
    auto throttlerConfig = New<NDistributedThrottler::TDistributedThrottlerServiceConfig>();
    throttlerConfig->Throttlers[FailedMessagesThrottlerId.Underlying()] =
        New<NDistributedThrottler::TDistributedThrottlerBucketConfig>();
    auto throttlerService = NDistributedThrottler::CreateDistributedThrottlerService(
        throttlerConfig,
        queue->GetInvoker(),
        context->Logger);
    auto server = NRpc::CreateLocalServer();
    server->RegisterService(throttlerService->GetRpcService());
    server->Start();
    context->DistributedThrottlerControllerChannelProvider = [channel = NRpc::CreateLocalChannel(server)] {
        return channel;
    };
    auto dynamic = New<TDynamicComputationContext>();
    dynamic->Throttlers = New<TDynamicPipelineSpec>()->Throttlers;
    dynamic->DynamicComputationSpec = New<TDynamicComputationSpec>();
    dynamic->DynamicComputationSpec->Draining = probe->Draining;
    dynamic->DynamicComputationSpec->MaxRowsPerBatch = NYTree::TSize(probe->MaxRowsPerBatch);
    dynamic->DynamicComputationSpec->MaxBytesPerBatch = NYTree::TSize(probe->MaxBytesPerBatch);
    if (probe->RepairRowLimit) {
        dynamic->FailureHandler->RepairedMessagesMaxRowsPerRead = *probe->RepairRowLimit;
    }
    if (probe->EmptyBatchBackoff) {
        dynamic->DynamicComputationSpec->EmptyBatchBackoff = *probe->EmptyBatchBackoff;
    }
    dynamic->DynamicPartitionSpec = ConvertTo<TDynamicPartitionSpecPtr>(TYsonStringBuf("{computation_partition_spec={};}"));
    auto runFinished = NewPromise<void>();
    auto futureRun = BIND([=] {
        auto finishGuard = Finally([runFinished] {
            runFinished.TrySet();
        });
        TIntrusivePtr<TUniversalComputationBase> computation;
        if (probe->CaptureReplay) {
            computation = New<TRecaptureTransform>(context, dynamic, probe);
        } else if (probe->Replay) {
            computation = New<TReplayTransform>(context, dynamic, probe);
        } else if (swift) {
            computation = New<TCaptureSwiftMap>(context, dynamic);
        } else {
            computation = New<TCaptureTransform>(context, dynamic);
        }
        auto watermarkState = New<TWatermarkState>();
        if (probe->BlockRepair) {
            watermarkState->CurrentTimestamp = TSystemTimestamp(2);
        }
        computation->UpdateWatermarkState(watermarkState);
        if (context->ProgressMode == EProgressMode::InflightWindows) {
            auto input = New<TStreamProgress>();
            input->State = EStreamState::Active;
            input->Epoch = dynamic->SpecGeneration;
            computation->SetInputProgress({{InputStreamId, input}});
        } else {
            auto input = New<TStreamTraverseData>();
            input->State = EStreamState::Active;
            input->InflightMetrics = New<TInflightMetrics>();
            computation->SetInputTraverse({{InputStreamId, input}});
        }
        static_cast<IComputation*>(computation.Get())->Run(New<TCaptureRunContext>(probe, context->StreamSpecStorage->GetSchema(InputStreamId)));
    }).AsyncVia(queue->GetInvoker())
        .Run();
    if (probe->CancelPendingRepair) {
        WaitFor(AllSucceeded<void>({probe->RepairReadStarted.ToFuture(), probe->EmptyEpochCommitted.ToFuture()}))
            .ThrowOnError();
        // Let the epoch reach its idle wait before canceling it.
        WaitFor(BIND([] {
        }).AsyncVia(queue->GetInvoker())
                .Run())
            .ThrowOnError();
        futureRun.Cancel(TError(NYT::EErrorCode::Canceled, "Canceled replay test"));
        const auto finished = WaitFor(runFinished.ToFuture().ToUncancelable().WithTimeout(TDuration::Seconds(5)));
        EXPECT_TRUE(finished.IsOK()) << ToString(finished);
        EXPECT_FALSE(probe->RepairResponse.IsSet());
        // Release the RPC even on failure so the test leaves no blocked background read.
        probe->RepairResponse.Set(TSelectRowsResult{.Rowset = MakeRepairRows("select")});
        WaitFor(runFinished.ToFuture().WithTimeout(TDuration::Seconds(5)))
            .ThrowOnError();
    }
    auto result = WaitFor(futureRun.WithTimeout(probe->RunTimeout));
    YT_UNUSED_FUTURE(server->Stop());
    return result;
}

class TFailedMessageCaptureTest
    : public TestWithParam<EProgressMode>
{ };

INSTANTIATE_TEST_SUITE_P(
    ProgressModes,
    TFailedMessageCaptureTest,
    Values(EProgressMode::Traverse, EProgressMode::InflightWindows),
    [] (const TestParamInfo<EProgressMode>& info) {
        return info.param == EProgressMode::Traverse ? "Traverse" : "InflightWindows";
    });

TEST_P(TFailedMessageCaptureTest, AcknowledgesOnlyAfterSuccessfulOrRecoveredCommit)
{
    for (auto outcome : {ECommitOutcome::Success, ECommitOutcome::Failure, ECommitOutcome::Uncertain}) {
        TCaptureProbe probe;
        probe.ProgressMode = GetParam();
        probe.Outcome = outcome;
        const auto error = RunCapture(&probe, /*swift*/ false);
        EXPECT_FALSE(error.IsOK());
        EXPECT_FALSE(probe.PrematureAcknowledgement);
        EXPECT_EQ(probe.CaptureAttempts, 1);
        EXPECT_EQ(probe.FailureTimestamp, 4'000u);
        EXPECT_EQ(probe.Captured, outcome != ECommitOutcome::Failure);
        EXPECT_EQ(probe.Acknowledged, outcome != ECommitOutcome::Failure ? 1 : 0);
        if (outcome != ECommitOutcome::Failure) {
            EXPECT_THAT(ToString(error), HasSubstr("Finished capture test"));
        }
    }
}

TEST_P(TFailedMessageCaptureTest, DisabledHandlerDoesNotAcknowledgeOrWrite)
{
    TCaptureProbe probe;
    probe.ProgressMode = GetParam();
    const auto error = RunCapture(&probe, /*swift*/ false, /*enabled*/ false);
    EXPECT_THAT(ToString(error), HasSubstr("Failure handler is disabled"));
    EXPECT_EQ(probe.CaptureAttempts, 0);
    EXPECT_EQ(probe.Acknowledged, 0);
}

TEST_P(TFailedMessageCaptureTest, RepairCommitsWithStateAndOutputWithoutNormalInputAcknowledgements)
{
    for (auto outcome : {ECommitOutcome::Success, ECommitOutcome::Failure, ECommitOutcome::Uncertain}) {
        TCaptureProbe probe;
        probe.ProgressMode = GetParam();
        probe.Replay = true;
        probe.Outcome = outcome;
        auto error = RunCapture(&probe, /*swift*/ false);
        EXPECT_FALSE(error.IsOK());
        EXPECT_EQ(probe.ReplayAttempts, 1);
        EXPECT_EQ(probe.Replayed, outcome != ECommitOutcome::Failure);
        EXPECT_EQ(probe.DedupLookups, 0);
        EXPECT_EQ(probe.Acknowledged, 0);
        if (outcome != ECommitOutcome::Failure) {
            EXPECT_THAT(ToString(error), HasSubstr("Finished replay test"));
        }
    }
}

TEST_P(TFailedMessageCaptureTest, RepairReadRetriesTransientError)
{
    TCaptureProbe probe;
    probe.ProgressMode = GetParam();
    probe.Replay = true;
    probe.RepairReadError = TError(NYT::EErrorCode::Timeout, "Transient repair read failure");
    const auto error = RunCapture(&probe, /*swift*/ false);
    EXPECT_THAT(ToString(error), HasSubstr("Finished replay test"));
    EXPECT_GE(probe.RepairReadAttempts, 2);
    EXPECT_EQ(probe.RepairReadAttemptsBeforeFirstInputBatch, 0);
    EXPECT_EQ(probe.ReplayAttempts, 1);
    EXPECT_TRUE(probe.Replayed);
}

TEST_P(TFailedMessageCaptureTest, EmptyBatchBackoffDoesNotCancelRepairRead)
{
    TCaptureProbe probe;
    probe.ProgressMode = GetParam();
    probe.Replay = true;
    probe.EmptyBatchBackoff = TDuration::MilliSeconds(10);
    probe.RunTimeout = TDuration::Seconds(10);
    probe.RepairReadDelay = TDuration::MilliSeconds(100);

    const auto error = RunCapture(&probe, /*swift*/ false);
    EXPECT_THAT(ToString(error), HasSubstr("Finished replay test"));
    EXPECT_GE(probe.Epochs, 2);
    EXPECT_EQ(probe.RepairReadAttempts, 1);
    EXPECT_EQ(probe.ReplayAttempts, 1);
    EXPECT_TRUE(probe.Replayed);
}

TEST_P(TFailedMessageCaptureTest, CancellationDoesNotWaitForUncancelableRepairRead)
{
    TCaptureProbe probe;
    probe.ProgressMode = GetParam();
    probe.Replay = true;
    probe.CancelPendingRepair = true;
    probe.EmptyBatchBackoff = TDuration::Minutes(1);

    const auto error = RunCapture(&probe, /*swift*/ false);
    EXPECT_TRUE(error.FindMatching(NYT::EErrorCode::Canceled));
    EXPECT_EQ(probe.RepairReadAttempts, 1);
    EXPECT_EQ(probe.ReplayAttempts, 0);
    EXPECT_FALSE(probe.Replayed);
}

TEST_P(TFailedMessageCaptureTest, RepairWaitDoesNotBlockOrdinaryMessagesOrTimers)
{
    for (bool quota : {false, true}) {
        TCaptureProbe probe;
        probe.ProgressMode = GetParam();
        probe.Replay = true;
        probe.BlockRepair = true;
        probe.BlockQuota = quota;
        const auto error = RunCapture(&probe, /*swift*/ false);
        EXPECT_THAT(ToString(error), HasSubstr("Finished replay test"));
        EXPECT_EQ(probe.OrdinaryProcessed, 1);
        EXPECT_EQ(probe.TimersProcessed, 1);
        EXPECT_EQ(probe.ReplayAttempts, 1);
        EXPECT_EQ(probe.RepairReadAttempts, 1);
        EXPECT_EQ(probe.Acknowledged, 1);
        EXPECT_TRUE(probe.Replayed);
    }
}

TEST_P(TFailedMessageCaptureTest, RepairReadFailureStopsComputation)
{
    TCaptureProbe probe;
    probe.ProgressMode = GetParam();
    probe.Replay = true;
    probe.RepairReadError = TError("Permanent repair read failure")
        .With(FlowNonRetriableAttribute, true);
    const auto error = RunCapture(&probe, /*swift*/ false);
    EXPECT_THAT(ToString(error), HasSubstr("Permanent repair read failure"));
    EXPECT_EQ(probe.RepairReadAttempts, 1);
    EXPECT_TRUE(probe.ProcessedBatchSizes.empty());
    EXPECT_EQ(probe.ReplayAttempts, 0);
    EXPECT_EQ(probe.Acknowledged, 0);
}

TEST_P(TFailedMessageCaptureTest, InvalidRepairPayloadStopsComputation)
{
    TCaptureProbe probe;
    probe.ProgressMode = GetParam();
    probe.Replay = true;
    probe.InvalidRepairPayload = true;
    const auto error = RunCapture(&probe, /*swift*/ false);
    EXPECT_THAT(ToString(error), HasSubstr("Repair payload does not preserve its grouping key"));
    EXPECT_EQ(probe.RepairReadAttempts, 1);
    EXPECT_TRUE(probe.ProcessedBatchSizes.empty());
    EXPECT_EQ(probe.ReplayAttempts, 0);
    EXPECT_EQ(probe.Acknowledged, 0);
}

TEST_P(TFailedMessageCaptureTest, MixedBatchDeduplicatesAndAcknowledgesOnlyOrdinaryInput)
{
    for (auto outcome : {ECommitOutcome::Success, ECommitOutcome::Failure, ECommitOutcome::Uncertain}) {
        TCaptureProbe probe;
        probe.ProgressMode = GetParam();
        probe.Replay = true;
        probe.MixedBatch = true;
        probe.Outcome = outcome;
        auto error = RunCapture(&probe, /*swift*/ false);
        EXPECT_FALSE(error.IsOK());
        EXPECT_THAT(probe.ProcessedBatchSizes, ElementsAre(2u));
        EXPECT_EQ(probe.ReplayAttempts, 1);
        EXPECT_EQ(probe.Replayed, outcome != ECommitOutcome::Failure);
        EXPECT_EQ(probe.DedupLookups, 1);
        EXPECT_EQ(probe.Deduplicated, 1);
        EXPECT_FALSE(probe.PrematureAcknowledgement);
        EXPECT_EQ(probe.Acknowledged, outcome != ECommitOutcome::Failure ? 1 : 0);
        if (outcome != ECommitOutcome::Failure) {
            EXPECT_THAT(ToString(error), HasSubstr("Finished replay test"));
        }
    }
}

TEST_P(TFailedMessageCaptureTest, SeveralRepairsShareAnEpochWithOrdinaryInput)
{
    for (auto outcome : {ECommitOutcome::Success, ECommitOutcome::Failure, ECommitOutcome::Uncertain}) {
        TCaptureProbe probe;
        probe.ProgressMode = GetParam();
        probe.Replay = true;
        probe.MixedBatch = true;
        probe.CaptureReplay = true;
        probe.RepairedMessageCount = 2;
        probe.RepairRowLimit = 2;
        probe.Outcome = outcome;
        auto error = RunCapture(&probe, /*swift*/ false);
        EXPECT_FALSE(error.IsOK());
        EXPECT_THAT(probe.ProcessedBatchSizes, ElementsAre(3u));
        EXPECT_EQ(probe.ReplayAttempts, 1);
        EXPECT_EQ(probe.Replayed, outcome != ECommitOutcome::Failure);
        EXPECT_EQ(probe.DedupLookups, 1);
        EXPECT_EQ(probe.Deduplicated, 1);
        EXPECT_FALSE(probe.PrematureAcknowledgement);
        EXPECT_EQ(probe.Acknowledged, outcome != ECommitOutcome::Failure ? 1 : 0);
    }
}

TEST_P(TFailedMessageCaptureTest, RepairBatchRespectsGlobalAndComputationLimits)
{
    auto checkBatch = [&] (std::optional<i64> repairLimit, i64 rowLimit, i64 byteLimit, int expectedCount) {
        TCaptureProbe probe;
        probe.ProgressMode = GetParam();
        probe.Replay = true;
        probe.MixedBatch = true;
        probe.AvailableRepairedMessageCount = 4;
        probe.RepairedMessageCount = expectedCount;
        probe.RepairRowLimit = repairLimit;
        probe.MaxRowsPerBatch = rowLimit;
        probe.MaxBytesPerBatch = byteLimit;
        auto error = RunCapture(&probe, /*swift*/ false);
        EXPECT_THAT(ToString(error), HasSubstr("Finished replay test"));
        EXPECT_THAT(probe.ProcessedBatchSizes, ElementsAre(expectedCount + 1));
        EXPECT_TRUE(probe.Replayed);
        EXPECT_EQ(probe.ReplayAttempts, 1);
    };
    checkBatch(std::nullopt, 100, 32_MB, 1);
    checkBatch(2, 100, 32_MB, 2);
    checkBatch(100, 2, 32_MB, 2);
    checkBatch(100, 100, 1, 1);
}

TEST_P(TFailedMessageCaptureTest, DrainingDoesNotReadRepairs)
{
    TCaptureProbe probe;
    probe.ProgressMode = GetParam();
    probe.Replay = true;
    probe.Draining = true;
    probe.RepairedMessageCount = 10;
    auto error = RunCapture(&probe, /*swift*/ false);
    EXPECT_THAT(ToString(error), HasSubstr("Finished draining test"));
    EXPECT_EQ(probe.RepairReadAttempts, 0);
    EXPECT_TRUE(probe.ProcessedBatchSizes.empty());
    EXPECT_EQ(probe.ReplayAttempts, 0);
}

TEST_P(TFailedMessageCaptureTest, FailedRedeliveryDoesNotFailSuccessfulRepairInTheSameBatch)
{
    TCaptureProbe probe;
    probe.ProgressMode = GetParam();
    probe.Replay = true;
    probe.MixedBatch = true;
    probe.RedeliveryFails = true;
    auto error = RunCapture(&probe, /*swift*/ false);
    EXPECT_THAT(ToString(error), HasSubstr("Finished replay test"));
    EXPECT_THAT(probe.ProcessedBatchSizes, ElementsAre(3u));
    EXPECT_EQ(probe.ReplayAttempts, 1);
    EXPECT_TRUE(probe.Replayed);
    EXPECT_EQ(probe.DedupLookups, 0);
    EXPECT_EQ(probe.Deduplicated, 0);
    EXPECT_FALSE(probe.PrematureAcknowledgement);
    EXPECT_EQ(probe.Acknowledged, 2);
}

TEST_P(TFailedMessageCaptureTest, RepeatedCapturePreservesStateAndOutputInTheSameEpoch)
{
    for (auto outcome : {ECommitOutcome::Success, ECommitOutcome::Failure, ECommitOutcome::Uncertain}) {
        TCaptureProbe probe;
        probe.ProgressMode = GetParam();
        probe.Replay = true;
        probe.CaptureReplay = true;
        probe.Outcome = outcome;
        auto error = RunCapture(&probe, /*swift*/ false);
        EXPECT_FALSE(error.IsOK());
        EXPECT_EQ(probe.ReplayAttempts, 1);
        EXPECT_EQ(probe.Replayed, outcome != ECommitOutcome::Failure);
        EXPECT_EQ(probe.DedupLookups, 0);
        EXPECT_EQ(probe.Acknowledged, 0);
        if (outcome != ECommitOutcome::Failure) {
            EXPECT_THAT(ToString(error), HasSubstr("Finished replay test"));
        }
    }
}

TEST_P(TFailedMessageCaptureTest, SwiftRejectsCaptureRegardlessOfPipelineFlag)
{
    for (bool enabled : {false, true}) {
        TCaptureProbe probe;
        probe.ProgressMode = GetParam();
        const auto error = RunCapture(&probe, /*swift*/ true, enabled);
        EXPECT_THAT(ToString(error), HasSubstr("supported only by transform and materialized source computations"));
        EXPECT_EQ(probe.CaptureAttempts, 0);
        EXPECT_EQ(probe.Acknowledged, 0);
    }
}

TEST_P(TFailedMessageCaptureTest, PipelineSpecDefaultsToDisabled)
{
    EXPECT_FALSE(New<TPipelineSpec>()->FailureHandler->Enabled);
    auto spec = ConvertTo<TPipelineSpecPtr>(TYsonStringBuf("{failure_handler={enabled=%true;};}"));
    EXPECT_TRUE(spec->FailureHandler->Enabled);
}

} // namespace
} // namespace NYT::NFlow
