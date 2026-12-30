#include "companion_ordered_source.h"

#include <yt/yt/flow/library/cpp/companion/client/companion_client.h>

#include <yt/yt/flow/library/cpp/companion/manager/companion_manager.h>

#include <yt/yt/flow/library/cpp/companion/proto/companion_service.pb.h>

#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/payload_validation.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/retrying_periodic_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/ephemeral_node_factory.h>

#include <library/cpp/yt/cpu_clock/clock.h>

#include <library/cpp/yt/yson_string/convert.h>

#include <algorithm>
#include <limits>

namespace NYT::NFlow::NCompanion {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

void TCompanionOrderedSourceParameters::Register(TRegistrar registrar)
{
    registrar.Parameter("connector_class", &TThis::ConnectorClass)
        .NonEmpty();
    registrar.Parameter("connector_parameters", &TThis::ConnectorParameters)
        .DefaultCtor([] {
            return GetEphemeralNodeFactory()->CreateMap();
        });
    registrar.Parameter("source_identity", &TThis::SourceIdentity)
        .NonEmpty();
    registrar.Parameter("list_partitions_period", &TThis::ListPartitionsPeriod)
        .Default(TDuration::Seconds(10))
        .GreaterThan(TDuration::Zero());

    registrar.Postprocessor([] (TThis* parameters) {
        THROW_ERROR_EXCEPTION_UNLESS(parameters->UpdateInfoPeriod > TDuration::Zero(),
            "Companion source update_info_period must be positive");
    });
}

////////////////////////////////////////////////////////////////////////////////

void TCompanionOrderedSourceControllerState::Register(TRegistrar registrar)
{
    registrar.Parameter("partition_indexes", &TThis::PartitionIndexes)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

namespace {

using TRequest = TCompanionOrderedSourceExecuteRequest;
using TResponse = TCompanionOrderedSourceExecuteResponse;

constexpr TDuration MinUpdateRetryBackoff = TDuration::Seconds(1);
constexpr TDuration MinReadRetryBackoff = TDuration::MilliSeconds(100);
constexpr TDuration MaxReadRetryBackoff = TDuration::Seconds(10);

constexpr int MaxReadRows = NProto::NCompanion::TReqOrderedSourceExecute::MAX_ROWS;
// Leave room for record metadata and the schema in the reply.
constexpr i64 MaxReadPayloadBytes = NProto::NCompanion::TReqOrderedSourceExecute::MAX_BYTES - 16_MB;

TCompanionOrderedSourceExecuteRequestPtr MakeRequest(
    const TCompanionOrderedSourceParameters& parameters,
    auto operation)
{
    auto request = New<TRequest>();
    request->ConnectorClass = parameters.ConnectorClass;
    request->Parameters = ConvertToYsonString(parameters.ConnectorParameters);
    request->SourceIdentity = parameters.SourceIdentity;
    request->Operation = std::move(operation);
    return request;
}

ICompanionClientPtr CreateConnectorClient(const auto& context)
{
    return context->GetStaticResource(CompanionManagerAlias)
        ->template As<TCompanionManager>()
        ->CreateCompanionClient(context->StatusProfiler, context->Profiler);
}

TExponentialBackoffOptions GetUpdateBackoffOptions(TDuration period)
{
    return {
        .InvocationCount = std::numeric_limits<int>::max(),
        .MinBackoff = std::min(MinUpdateRetryBackoff, period),
        .MaxBackoff = period,
    };
}

TExponentialBackoffOptions GetReadBackoffOptions()
{
    return {
        .InvocationCount = std::numeric_limits<int>::max(),
        .MinBackoff = MinReadRetryBackoff,
        .MaxBackoff = MaxReadRetryBackoff,
    };
}

template <class TResult>
TResult GetResultOrThrow(
    const TCompanionOrderedSourceExecuteResponsePtr& response,
    const std::string& connectorClass,
    bool stableReplayRequired)
{
    if (const auto* error = std::get_if<TError>(&response->Result)) {
        THROW_ERROR_EXCEPTION("Companion source operation failed")
            .With("connector_class", connectorClass)
            .With(*error);
    }
    THROW_ERROR_EXCEPTION_IF(stableReplayRequired && !response->ReplayStable,
        "Companion connector %Qv does not guarantee stable replay",
        connectorClass);

    return std::get<TResult>(std::move(response->Result));
}

template <class TResult>
TResult Execute(
    const ICompanionClientPtr& client,
    const TCompanionOrderedSourceParameters& parameters,
    auto operation,
    bool stableReplayRequired)
{
    auto response = WaitFor(client->OrderedSourceExecute(MakeRequest(parameters, std::move(operation))))
        .ValueOrThrow();
    return GetResultOrThrow<TResult>(response, parameters.ConnectorClass, stableReplayRequired);
}

int GetPartitionIndexOrThrow(const TKey& key)
{
    THROW_ERROR_EXCEPTION_UNLESS(key.Underlying().GetCount() == 2, "Invalid companion source key")
        .With("key", key);
    const auto index = FromUnversionedValue<i64>(key.Underlying()[1]);
    THROW_ERROR_EXCEPTION_UNLESS(index >= 0 && index <= std::numeric_limits<int>::max(),
        "Invalid companion source partition index %v",
        index);
    return static_cast<int>(index);
}

TPayload DecodeConnectorSourcePayload(std::string_view bytes, const TTableSchemaPtr& schema)
{
    // The row decoder trusts its input, so validate the wire form of a payload that crossed
    // a process boundary first.
    THROW_ERROR_EXCEPTION_UNLESS(schema, "Companion source batch omitted the payload schema");
    THROW_ERROR_EXCEPTION_IF(bytes.empty(), "Companion source payload is empty");
    const auto* begin = bytes.data();
    const auto* end = begin + bytes.size();
    ValidateSerializedRow(begin, end, schema->GetColumnCount());
    TPayload payload;
    DeserializeFromBuffer(begin, end, &payload.Underlying());
    DoValidatePayload("companion source payload", payload, "batch schema", schema)
        .ThrowOnError();
    return payload;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TCompanionOrderedSourceController::~TCompanionOrderedSourceController()
{
    if (TopologyExecutor_) {
        YT_UNUSED_FUTURE(TopologyExecutor_->Stop());
    }
}

void TCompanionOrderedSourceController::Init(IInitContextPtr initContext)
{
    initContext->InitClient<TCompanionOrderedSourceControllerState>(State_, "companion_topology_v0");
    auto parameters = GetParameters();
    auto client = CreateConnectorClient(GetContext());
    auto errorState = GetContext()->StatusProfiler->ErrorState("/companion_connector/list_partitions");

    TopologyExecutor_ = New<TRetryingPeriodicExecutor>(
        GetContext()->Invoker,
        BIND([weakThis = MakeWeak(this), parameters, client, errorState] {
            try {
                auto result = Execute<TResponse::TListPartitions>(
                    client,
                    *parameters,
                    TRequest::TListPartitions{},
                    /*stableReplayRequired*/ false);
                auto& partitions = result.PartitionIndexes;
                std::sort(partitions.begin(), partitions.end());
                THROW_ERROR_EXCEPTION_IF(
                    (!partitions.empty() && partitions.front() < 0) ||
                        std::adjacent_find(partitions.begin(), partitions.end()) != partitions.end(),
                    "Companion source returned invalid partition indexes");
                if (auto this_ = weakThis.Lock()) {
                    this_->State_->PartitionIndexes = std::move(partitions);
                    errorState->ClearError();
                }
                return TError();
            } catch (const std::exception& ex) {
                auto error = TError("Failed to list companion source partitions").With(ex);
                if (auto this_ = weakThis.Lock()) {
                    errorState->SetError(error);
                }
                return error;
            }
        }),
        TPeriodicExecutorOptions::WithJitter(parameters->ListPartitionsPeriod),
        GetUpdateBackoffOptions(parameters->ListPartitionsPeriod));
    TopologyExecutor_->Start();
    TopologyExecutor_->ScheduleOutOfBand();
}

std::optional<THashMap<TKey, IMapNodePtr>> TCompanionOrderedSourceController::ListKeys()
{
    const auto& partitions = State_->PartitionIndexes;
    if (!partitions) {
        return std::nullopt;
    }
    const auto identity = GetSourceIdentity();
    auto partitionSpec = GetEphemeralNodeFactory()->CreateMap();
    THashMap<TKey, IMapNodePtr> keys;
    keys.reserve(partitions->size());
    for (const auto index : *partitions) {
        keys.emplace(MakeKey(TStringBuf(identity), index), partitionSpec);
    }
    return keys;
}

std::string TCompanionOrderedSourceController::GetSourceIdentity() const
{
    return MakeSourceIdentity(GetParameters()->SourceIdentity);
}

////////////////////////////////////////////////////////////////////////////////

TCompanionOrderedSource::TCompanionOrderedSource(
    TSourceContextPtr context,
    TDynamicSourceContextPtr dynamicContext)
    : TIntegerOffsetOrderedSourceBase(std::move(context), std::move(dynamicContext))
    , PartitionIndex_(GetPartitionIndexOrThrow(GetContext()->SourceKey))
    , ReadBackoff_(GetReadBackoffOptions())
{ }

void TCompanionOrderedSource::DoInit()
{
    Client_ = CreateConnectorClient(GetContext());
    DescribeErrorState_ = CreateAvailabilityErrorState("/companion_connector/describe_partition");
    ReadErrorState_ = CreateAvailabilityErrorState("/companion_connector/read");
    AdvanceErrorState_ = GetContext()->StatusProfiler->ErrorState("/companion_connector/advance_consumer");

    PartitionInfoExecutor_ = New<TRetryingPeriodicExecutor>(
        GetContext()->SerializedInvoker,
        BIND([weakThis = MakeWeak(this)] {
            auto this_ = weakThis.Lock();
            return this_ ? this_->TryUpdatePartitionInfo() : TError();
        }),
        TPeriodicExecutorOptions::WithJitter(GetParameters()->UpdateInfoPeriod),
        GetUpdateBackoffOptions(GetParameters()->UpdateInfoPeriod));
    PartitionInfoExecutor_->Start();
    PartitionInfoExecutor_->ScheduleOutOfBand();
}

void TCompanionOrderedSource::DoTerminate()
{
    Terminated_ = true;
    if (PartitionInfoExecutor_) {
        YT_UNUSED_FUTURE(PartitionInfoExecutor_->Stop());
    }
    const auto error = TError(NYT::EErrorCode::Canceled, "Companion ordered source terminated");
    if (ReadOperation_) {
        ReadOperation_.Cancel(error);
    }
    CancelPendingRead(error);
}

void TCompanionOrderedSource::DoReportPersistedOffset(TOffset offsetExclusive)
{
    PersistedOffset_ = OffsetToInt(offsetExclusive);
    if (ConsumerOffset_ && PersistedOffset_ > *ConsumerOffset_) {
        PartitionInfoExecutor_->ScheduleOutOfBand();
    }
}

TOrderedSourcePartitionInfo TCompanionOrderedSource::DescribePartition()
{
    const TOrderedSourcePartitionQuery query{
        .PartitionIndex = PartitionIndex_,
        .Finite = IsFinite(),
        .ReadStartToken = ReadStartToken_,
    };
    auto description = Execute<TOrderedSourcePartitionInfo>(Client_, *GetParameters(), query, AreStableReadGroupsEnabled());
    THROW_ERROR_EXCEPTION_UNLESS(
        description.ConsumerOffset >= 0 && description.AvailableFrom >= 0 &&
            (!description.EndOffset || *description.EndOffset >= description.AvailableFrom),
        "Companion source returned invalid partition offsets");
    if (query.Finite) {
        THROW_ERROR_EXCEPTION_UNLESS(
            description.ReadStartToken && (!query.ReadStartToken || query.ReadStartToken == description.ReadStartToken),
            "Finite companion source reply must echo the read start token of the first description");
    } else {
        THROW_ERROR_EXCEPTION_IF(description.ReadStartToken, "Streaming companion source returned an unexpected read start token");
    }
    return description;
}

TError TCompanionOrderedSource::TryUpdatePartitionInfo()
{
    if (Terminated_) {
        return {};
    }
    try {
        const auto startInstant = TInstant::Now();
        auto description = DescribePartition();
        if (Terminated_) {
            return {};
        }
        ConsumerOffset_ = description.ConsumerOffset;
        AvailableReadFrom_ = std::max({AvailableReadFrom_.value_or(0), *ConsumerOffset_, description.AvailableFrom});
        ReadStartToken_ = std::move(description.ReadStartToken);
        UpdatePartitionInfo({
            .CommittedOffsetExclusive = IntToOffset(*AvailableReadFrom_),
            .MaxOffsetExclusive = description.EndOffset
                ? std::optional(IntToOffset(*description.EndOffset))
                : std::nullopt,
            .UpdateInstant = startInstant,
            .Repositioned = *ConsumerOffset_ >= description.AvailableFrom,
        });
        DescribeErrorState_->ClearError();
    } catch (const std::exception& ex) {
        auto error = TError("Failed to describe companion source partition").With(ex);
        if (!Terminated_) {
            DescribeErrorState_->SetError(error);
        }
        return error;
    }

    return TryAdvanceConsumer();
}

TError TCompanionOrderedSource::TryAdvanceConsumer()
{
    if (PersistedOffset_ <= *ConsumerOffset_) {
        AdvanceErrorState_->ClearError();
        return {};
    }
    const auto target = PersistedOffset_;
    try {
        const auto confirmed = Execute<TResponse::TAdvanceConsumer>(
            Client_,
            *GetParameters(),
            TRequest::TAdvanceConsumer{.PartitionIndex = PartitionIndex_, .TargetOffset = target},
            AreStableReadGroupsEnabled())
            .ConfirmedOffset;
        if (Terminated_) {
            return {};
        }
        THROW_ERROR_EXCEPTION_IF(confirmed < target,
            "Companion source confirmed consumer offset %v below target %v",
            confirmed,
            target);
        ConsumerOffset_ = confirmed;
        AvailableReadFrom_ = std::max(*AvailableReadFrom_, confirmed);
        UpdatePartitionInfo({
            .CommittedOffsetExclusive = IntToOffset(*AvailableReadFrom_),
            .Repositioned = confirmed > target,
        });
        AdvanceErrorState_->ClearError();
        return {};
    } catch (const std::exception& ex) {
        auto error = TError("Failed to advance companion source consumer").With(ex);
        if (!Terminated_) {
            AdvanceErrorState_->SetError(error);
        }
        return error;
    }
}

auto TCompanionOrderedSource::DoReadNextBatch(
    const TMessageBatcherSettingsPtr& settings,
    TOffset nextOffset,
    std::optional<TOffset> offsetLimitExclusive) -> TFuture<std::vector<TRecord>>
{
    return ReadRecords(settings, std::move(nextOffset), std::move(offsetLimitExclusive), /*wholeRange*/ false);
}

auto TCompanionOrderedSource::DoReadRange(
    const TMessageBatcherSettingsPtr& settings,
    TOffset nextOffset,
    TOffset endExclusive) -> TFuture<std::vector<TRecord>>
{
    ReplayTrimmedOffset_.reset();
    return ReadRecords(settings, std::move(nextOffset), std::move(endExclusive), /*wholeRange*/ true);
}

auto TCompanionOrderedSource::ReadRecords(
    const TMessageBatcherSettingsPtr& settings,
    TOffset nextOffset,
    std::optional<TOffset> offsetLimitExclusive,
    bool wholeRange) -> TFuture<std::vector<TRecord>>
{
    auto futureRead = BIND(
        &TCompanionOrderedSource::ReadBatch,
        MakeStrong(this),
        settings,
        OffsetToInt(nextOffset),
        offsetLimitExclusive ? std::optional(OffsetToInt(*offsetLimitExclusive)) : std::nullopt,
        wholeRange,
        GetInstant() + settings->BatchDuration)
        .AsyncVia(GetContext()->SerializedInvoker)
        .Run();
    ReadOperation_ = futureRead.AsCancelable();
    return futureRead;
}

void TCompanionOrderedSource::CancelPendingRead(const TError& error)
{
    if (auto pendingRead = std::exchange(PendingRead_, std::nullopt)) {
        pendingRead->FutureResponse.Cancel(error);
    }
}

TFuture<std::optional<TOffset>> TCompanionOrderedSource::DoFetchTrimmedOffset()
{
    if (ReplayTrimmedOffset_) {
        return MakeFuture(ReplayTrimmedOffset_);
    }

    // Let the pending read finish and the periodic updater establish the first finite token.
    if (PendingRead_ || (IsFinite() && !ReadStartToken_)) {
        return MakeFuture(std::optional<TOffset>{});
    }

    auto futureFetch = BIND([this, this_ = MakeStrong(this)] () -> std::optional<TOffset> {
        THROW_ERROR_EXCEPTION_IF(Terminated_, NYT::EErrorCode::Canceled, "Companion ordered source terminated");

        auto description = DescribePartition();
        THROW_ERROR_EXCEPTION_IF(Terminated_, NYT::EErrorCode::Canceled, "Companion ordered source terminated");
        return IntToOffset(description.AvailableFrom);
    })
        .AsyncVia(GetContext()->SerializedInvoker)
        .Run();
    ReadOperation_ = futureFetch.AsCancelable();
    return futureFetch;
}

auto TCompanionOrderedSource::ReadBatch(
    const TMessageBatcherSettingsPtr& settings,
    i64 nextOffset,
    std::optional<i64> offsetLimitExclusive,
    bool wholeRange,
    TInstant deadline) -> std::vector<TRecord>
{
    if (Terminated_) {
        return {};
    }

    TMessageBatchLimiter limiter(settings->MaxRowsPerBatch, settings->MaxBytesPerBatch);
    if ((!wholeRange && limiter.IsFull()) || (offsetLimitExclusive && nextOffset >= *offsetLimitExclusive)) {
        CancelPendingRead(TError(NYT::EErrorCode::Canceled, "Companion source read disabled"));
        return {};
    }

    if (!AvailableReadFrom_ || nextOffset < *AvailableReadFrom_) {
        CancelPendingRead(TError(NYT::EErrorCode::Canceled, "Companion source read offset is unavailable"));
        TDelayedExecutor::WaitForDuration(deadline - GetInstant());
        return {};
    }
    const auto now = GetCpuInstant();
    if (ReadRetryDeadline_ && now < *ReadRetryDeadline_) {
        TDelayedExecutor::WaitForDuration(std::min(
            deadline - GetInstant(),
            CpuDurationToDuration(*ReadRetryDeadline_ - now)));
        return {};
    }

    // Keep positive pull limits during replay, even though several pulls may form one group.
    // A zero live limit must still allow replay to finish.
    const TOrderedSourceReadRequest read{
        .PartitionIndex = PartitionIndex_,
        .FromOffset = nextOffset,
        .UntilOffsetExclusive = offsetLimitExclusive,
        .MaxRows = settings->MaxRowsPerBatch > 0
            ? static_cast<int>(std::min<i64>(settings->MaxRowsPerBatch, MaxReadRows))
            : MaxReadRows,
        .MaxBytes = settings->MaxBytesPerBatch > 0
            ? std::min<i64>(settings->MaxBytesPerBatch, MaxReadPayloadBytes)
            : MaxReadPayloadBytes,
    };
    if (PendingRead_) {
        const auto& pending = PendingRead_->Request;
        if (pending.FromOffset != read.FromOffset || pending.UntilOffsetExclusive != read.UntilOffsetExclusive ||
            pending.MaxRows != read.MaxRows || pending.MaxBytes != read.MaxBytes)
        {
            CancelPendingRead(TError(NYT::EErrorCode::Canceled, "Companion source read bounds changed"));
        }
    }

    try {
        if (!PendingRead_) {
            auto futureResponse = Client_->OrderedSourceExecute(MakeRequest(*GetParameters(), read));
            PendingRead_.emplace(TPendingRead{read, std::move(futureResponse)});
        }

        if (GetInstant() < deadline) {
            WaitUntilSet(PendingRead_->FutureResponse.AsVoid(), TWaitOptions{.AlwaysYieldFiber = false, .Deadline = deadline});
        }
        if (Terminated_) {
            return {};
        }
        if (nextOffset < *AvailableReadFrom_) {
            CancelPendingRead(TError(NYT::EErrorCode::Canceled, "Companion source read offset is unavailable"));
            return {};
        }
        if (!PendingRead_->FutureResponse.IsSet()) {
            return {};
        }

        auto pending = *std::exchange(PendingRead_, std::nullopt);
        auto response = pending.FutureResponse.GetOrCrash()
            .ValueOrThrow();
        auto batch = GetResultOrThrow<TResponse::TRead>(response, GetParameters()->ConnectorClass, AreStableReadGroupsEnabled());
        auto records = DecodeRead(read, batch, wholeRange ? nullptr : &limiter);
        if (wholeRange && !records.empty() && batch.Records.front().Offset > nextOffset) {
            // Hosted sources return dense ranges. A leading gap proves a trim on the serving
            // replica; a separate description could lag behind that read.
            ReplayTrimmedOffset_ = records.front().Offset;
        }
        ReadErrorState_->ClearError();
        ReadRetryDeadline_.reset();
        ReadBackoff_.Restart();
        if (records.empty() && !wholeRange) {
            TDelayedExecutor::WaitForDuration(deadline - GetInstant());
        }
        return records;
    } catch (const TFiberCanceledException&) {
        CancelPendingRead(TError(NYT::EErrorCode::Canceled, "Companion source read canceled"));
        throw;
    } catch (const std::exception& ex) {
        if (!Terminated_) {
            ReadErrorState_->SetError(TError("Failed to read companion source partition").With(ex));
            ReadBackoff_.Next();
            ReadRetryDeadline_ = GetCpuInstant() + DurationToCpuDuration(ReadBackoff_.GetBackoff());
        }
        return {};
    }
}

auto TCompanionOrderedSource::DecodeRead(
    const TOrderedSourceReadRequest& request,
    const TResponse::TRead& batch,
    TMessageBatchLimiter* limiter) -> std::vector<TRecord>
{
    if (batch.Schema && batch.Schema != ReadSchemaBytes_) {
        auto schema = ConvertTo<TTableSchemaPtr>(batch.Schema);
        THROW_ERROR_EXCEPTION_UNLESS(schema, "Invalid companion source payload schema");
        // Flow caches payload converters by schema pointer.
        if (!ReadSchema_ || *schema != *ReadSchema_) {
            ReadSchema_ = std::move(schema);
        }
        ReadSchemaBytes_ = batch.Schema;
    }

    std::vector<TRecord> records;
    records.reserve(batch.Records.size());
    std::optional<i64> nextOffset;
    for (const auto& record : batch.Records) {
        // The serving replica may have trimmed the prefix since the last description.
        THROW_ERROR_EXCEPTION_UNLESS(
            record.Offset >= request.FromOffset && (!nextOffset || record.Offset == *nextOffset) &&
                record.Offset < std::numeric_limits<i64>::max() &&
                (!request.UntilOffsetExclusive || record.Offset < *request.UntilOffsetExclusive),
            "Companion source read returned offset %v outside its requested dense range",
            record.Offset)
            .With("expected_offset", nextOffset.value_or(request.FromOffset));
        nextOffset = record.Offset + 1;
        THROW_ERROR_EXCEPTION_UNLESS(
            record.WriteTimestamp > ZeroSystemTimestamp && record.WriteTimestamp <= MaxAdequateTimestamp &&
                record.EventTimestamp > ZeroSystemTimestamp && record.EventTimestamp <= MaxAdequateTimestamp,
            "Companion source record has invalid timestamps")
            .With("offset", record.Offset);
        THROW_ERROR_EXCEPTION_IF(
            record.EventWatermark && *record.EventWatermark > MaxAdequateTimestamp && *record.EventWatermark != InfinitySystemTimestamp,
            "Companion source record has an invalid event watermark")
            .With("offset", record.Offset);

        auto& decoded = records.emplace_back(TRecord{
            .Offset = IntToOffset(record.Offset),
            .WriteTimestamp = record.WriteTimestamp,
            .CreateTimestamp = record.EventTimestamp,
            .PayloadSchema = batch.Schema ? ReadSchema_ : nullptr,
            .WriteTimeMilliseconds = record.WriteTimeMilliseconds,
        });
        if (!record.Payload || record.EventWatermark) {
            decoded.Meta.emplace();
            decoded.Meta->PureHeartbeat = !record.Payload;
            decoded.Meta->EventWatermark = record.EventWatermark;
        }
        if (record.Payload) {
            auto& payload = decoded.Payloads.emplace_back(DecodeConnectorSourcePayload(*record.Payload, decoded.PayloadSchema));
            if (limiter) {
                limiter->Add(sizeof(TMessage) + payload.Underlying().GetSpaceUsed());
                // Include the row crossing the limit. The next read starts at the first unconsumed offset.
                if (limiter->IsFull()) {
                    break;
                }
            }
        }
    }
    return records;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
