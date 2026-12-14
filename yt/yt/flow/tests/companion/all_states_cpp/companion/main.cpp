#include <yt/yt/flow/tests/companion/all_states_cpp/state_migration_counter.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/runtime_context.h>
#include <yt/yt/flow/library/cpp/common/runtime_init_context.h>

#include <yt/yt/flow/library/cpp/computation/simple_external_state_manager.h>

#include <yt/yt/flow/library/cpp/companion/server/companion_main.h>
#include <yt/yt/flow/library/cpp/companion/server/pipeline.h>

#include <yt/yt/library/profiling/sensor.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <util/string/hex.h>

#include <util/system/file.h>
#include <util/system/fs.h>
#include <util/system/getpid.h>

namespace NYT::NFlow::NCompanionTest {

////////////////////////////////////////////////////////////////////////////////

//! Fails the batch unless the worker sent the epoch timestamp, and the sequence number when
//! |requireSeqNo| is set.
void ValidateEpochState(const IRuntimeContextPtr& context, bool requireSeqNo)
{
    THROW_ERROR_EXCEPTION_IF(context->GetCurrentTimestamp() == TSystemTimestamp(0),
        "Companion received a zero epoch timestamp");
    if (requireSeqNo) {
        THROW_ERROR_EXCEPTION_IF(context->GetEpochUniqueSeqNo() == TUniqueSeqNo(0),
            "Companion received a zero epoch sequence number");
    }
}

////////////////////////////////////////////////////////////////////////////////

//! Enriches source rows with partition-local sequence numbers and joined metadata. Requires the
//! partition id and the epoch timestamp from the worker.
class TStatefulSourceFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        initContext->InitClient(Sequence_, "reader-state");
        initContext->InitExternalStateClient(Metadata_, "/word-metadata");
        Y_UNUSED(initContext->GetPartitionId());
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        ValidateEpochState(context, /*requireSeqNo*/ false);

        auto sequence = Sequence_.GetState(message);
        ++*sequence;

        auto metadata = Metadata_.GetState(message);
        auto builder = context->MakeOutputMessageBuilder();
        builder.Payload().Set<std::string>(GetColumnValue<std::string>(message, "word"), "word");
        builder.Payload().Set<i64>(*sequence, "source_sequence");
        builder.Payload().Set<std::string>(metadata->GetColumnValue<std::string>("tag"), "tag");
        output->AddMessage(builder.Finish());
    }

private:
    TMutableStateKeyClient<i64> Sequence_;
    TJoinedStateKeyClient<TSimpleExternalState> Metadata_;
};

////////////////////////////////////////////////////////////////////////////////

//! Counts words in internal and external state, then emits first occurrences with joined weights.
//! Requires the partition id and the epoch timestamp and sequence number from the worker.
class TWordCountAllStatesFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        initContext->InitClient(Counter_, "word-state");
        initContext->InitExternalStateClient(External_, "/word-state-external");
        initContext->InitExternalStateClient(TagMetadata_, "/tag-metadata");
        static const auto ProcessedMessages =
            initContext->GetProfiler().Counter("/processed_message_count");
        ProcessedMessages_ = ProcessedMessages;
        Y_UNUSED(initContext->GetPartitionId());
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        ValidateEpochState(context, /*requireSeqNo*/ true);
        ProcessedMessages_.Increment();

        auto count = Counter_.GetState(message);
        *count += 1;

        auto external = External_.GetState(message->Key);
        {
            TPayloadBuilder builder(external->Schema);
            builder.Set(*count, "count");
            external->Payload = builder.Finish();
        }

        if (*count == 1) {
            auto tagMetadata = TagMetadata_.GetState(message);
            auto builder = context->MakeOutputMessageBuilder();
            builder.Payload().Set<std::string>(GetColumnValue<std::string>(message, "word"), "word");
            builder.Payload().Set<i64>(tagMetadata->GetColumnValue<i64>("weight"), "tag_weight");
            output->AddMessage(builder.Finish());
        }
    }

private:
    TMutableStateKeyClient<i64> Counter_;
    TMutableStateKeyClient<TSimpleExternalState> External_;
    TJoinedStateKeyClient<TSimpleExternalState> TagMetadata_;
    NProfiling::TCounter ProcessedMessages_;
};

////////////////////////////////////////////////////////////////////////////////

class TThrottledFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& context) override
    {
        Source_ = context->GetComputationId() == TComputationId("quota-reader");
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        ++InvocationCount_;
        auto word = GetColumnValue<std::string>(message, "word");
        if (!Shared_) {
            Shared_ = context->GetThrottlerOrThrow(TThrottlerId("shared"));
            Api_ = context->GetThrottlerOrThrow(TThrottlerId("api"));
        }

        // The worker has already charged one shared unit for this input row.
        NConcurrency::WaitFor(Shared_->Throttle(1))
            .ThrowOnError();

        auto started = TInstant::Now();
        auto current = context->TryGetThrottler(TThrottlerId("api"));
        if (word == "removed") {
            THROW_ERROR_EXCEPTION_IF(current, "Removed throttler is still visible");
            auto error = NConcurrency::WaitFor(Api_->Throttle(1));
            THROW_ERROR_EXCEPTION_IF(error.IsOK(), "Saved handle admitted a request after removal");
        } else {
            THROW_ERROR_EXCEPTION_UNLESS(current, "Missing configured throttler");
            i64 amount = 1;
            if (Source_ && word == "slow") {
                amount = 14;
            } else if (word == "restarted") {
                // Make each recovered job's admission larger than all its earlier API requests combined.
                amount = 100;
            }
            NConcurrency::WaitFor(Api_->Throttle(amount))
                .ThrowOnError();
        }

        auto builder = context->MakeOutputMessageBuilder();
        builder.Payload().Set<std::string>(word, "word");
        if (Source_) {
            builder.Payload().Set<i64>(InvocationCount_, "source_count");
            builder.Payload().Set<i64>((TInstant::Now() - started).MilliSeconds(), "wait_ms");
        } else {
            builder.Payload().Set<i64>(GetColumnValue<i64>(message, "source_count"), "source_count");
            builder.Payload().Set<i64>(GetColumnValue<i64>(message, "wait_ms"), "wait_ms");
            builder.Payload().Set<i64>(InvocationCount_, "transform_count");
            builder.Payload().Set<i64>(static_cast<i64>(GetPID()), "pid");
        }
        output->AddMessage(builder.Finish());
    }

private:
    bool Source_ = false;
    i64 InvocationCount_ = 0;
    NConcurrency::IThroughputThrottlerPtr Shared_;
    NConcurrency::IThroughputThrottlerPtr Api_;
};

////////////////////////////////////////////////////////////////////////////////

class TAlignmentWatermarkProbeFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        const TWatermarkAlignmentGroup group("test-group");
        auto state = context->GetEpochWatermarkState();
        auto builder = context->MakeOutputMessageBuilder();
        builder.Payload().Set(GetColumnValue<std::string>(*message, "word"), "word");
        builder.Payload().Set(state->GetEventWatermark(message->StreamId).Underlying(), "stream_event_watermark");
        builder.Payload().Set(state->GetSystemWatermark(message->StreamId).Underlying(), "stream_system_watermark");
        builder.Payload().Set(state->GetAlignmentEventWatermark(group).Underlying(), "group_event_watermark");
        builder.Payload().Set(state->GetAlignmentSystemWatermark(group).Underlying(), "group_system_watermark");
        output->AddMessage(builder.Finish());
    }
};

////////////////////////////////////////////////////////////////////////////////

class TSwiftJoinSourceFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto word = GetColumnValue<std::string>(message, "word");
        auto builder = context->MakeOutputMessageBuilder(TStreamId(word == "filtered" ? "filtered" : "lookup"));
        builder.Payload().Set<std::string>(word, "word");
        builder.Payload().Set<std::string>(word == "missing" ? "absent" : "reference", "tag");
        output->AddMessage(builder.Finish());
    }
};

class TSwiftJoinFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& context) override
    {
        context->InitExternalStateClient(Metadata_, "/tag-metadata");
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto word = GetColumnValue<std::string>(message, "word");
        i64 weight = -2;
        if (message->StreamId == TStreamId("filtered")) {
            // The reference exists, but the filtered stream must not preload it.
            auto reference = Metadata_.GetState(MakeKey(TStringBuf("reference")));

            THROW_ERROR_EXCEPTION_IF(reference.IsInitialized(), "Filtered batch received a reference row");
        } else {
            auto metadata = Metadata_.GetState(message);

            THROW_ERROR_EXCEPTION_UNLESS(metadata.IsInitialized(), "Lookup batch did not receive joined state");

            if (word == "missing") {
                THROW_ERROR_EXCEPTION_UNLESS(metadata.IsEmpty(), "Missing reference row must be empty");
                THROW_ERROR_EXCEPTION_IF(metadata->GetColumnValue<std::optional<i64>>("weight"), "Missing reference row has a weight");

                weight = -1;
            } else {
                weight = metadata->GetColumnValue<i64>("weight");
            }
        }

        const int outputCount = word == "replay" ? 2 : 1;
        for (int ordinal = 0; ordinal < outputCount; ++ordinal) {
            auto builder = context->MakeOutputMessageBuilder();
            builder.Payload().Set<std::string>(word, "word");
            builder.Payload().Set<i64>(weight, "tag_weight");
            builder.Payload().Set<i64>(ordinal, "ordinal");
            builder.Payload().Set<std::string>(std::string(message->MessageId.Underlying()), "parent_id");
            output->AddMessage(builder.Finish());
        }
    }

private:
    TJoinedStateKeyClient<TSimpleExternalState> Metadata_;
};

struct TSwiftJoinDeliveryParameters
    : public NYTree::TYsonStruct
{
    std::optional<std::string> ObservationsPath;
    std::optional<std::string> ReleasePath;

    REGISTER_YSON_STRUCT(TSwiftJoinDeliveryParameters);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("observations_path", &TThis::ObservationsPath)
            .Default();
        registrar.Parameter("release_path", &TThis::ReleasePath)
            .Default();
    }
};

// The Swift observer records both children while the final Transform holds acknowledgement.
class TSwiftJoinDeliveryFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& context) override
    {
        Parameters_ = context->GetParameters<TSwiftJoinDeliveryParameters>();
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto word = GetColumnValue<std::string>(message, "word");
        auto weight = GetColumnValue<i64>(message, "tag_weight");
        auto ordinal = GetColumnValue<i64>(message, "ordinal");
        if (word == "replay") {
            if (Parameters_->ObservationsPath) {
                auto parentId = GetColumnValue<std::string>(message, "parent_id");
                auto suffix = TOutputMessageIdSuffix::FromSequenceNumber().Resolve(*message, ordinal);

                YT_VERIFY(message->MessageId == GenerateInheritedMessageId(TMessageId(parentId), message->StreamId, suffix));

                auto parentIdHex = HexEncode(parentId);
                auto messageIdHex = HexEncode(message->MessageId.Underlying());
                auto line = Format("%v\t%v\t%v\t%v\t%v\t%v\n", parentIdHex, messageIdHex, message->Key, ordinal, weight, GetPID());
                TFile::ForAppend(TString(*Parameters_->ObservationsPath)).Write(line.data(), line.size());
            }

            if (Parameters_->ReleasePath) {
                TFile::ForAppend(TString(*Parameters_->ReleasePath + ".entered")).Close();
                while (!NFs::Exists(TString(*Parameters_->ReleasePath))) {
                    NConcurrency::TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(20));
                }
            }
        }

        auto builder = context->MakeOutputMessageBuilder();
        builder.Payload().Set<std::string>(word, "word");
        builder.Payload().Set<i64>(weight, "tag_weight");
        builder.Payload().Set<i64>(ordinal, "ordinal");
        output->AddMessage(builder.Finish());
    }

private:
    TIntrusivePtr<TSwiftJoinDeliveryParameters> Parameters_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionTest

int main(int argc, const char** argv)
{
    using namespace NYT::NFlow::NCompanionTest;

    NYT::NFlow::NCompanionServer::TPipeline pipeline;
    pipeline.AddSource<TStatefulSourceFunction>("reader");
    pipeline.AddTransform<TWordCountAllStatesFunction>("counter");
    pipeline.AddSource<TThrottledFunction>("quota-reader");
    pipeline.AddTransform<TThrottledFunction>("quota-transform");
    pipeline.AddTransform<TAlignmentWatermarkProbeFunction>("probe");
    pipeline.AddTransform<TStateMigrationCounter>("state-migration-counter");
    pipeline.AddTransform<TStateMigrationMapCounter>("state-migration-map-counter");
    pipeline.AddSource<TSwiftJoinSourceFunction>("join-reader");
    pipeline.AddTransform<TSwiftJoinFunction>("join");
    pipeline.AddTransform<TSwiftJoinDeliveryFunction, TSwiftJoinDeliveryParameters>("observe");
    pipeline.AddTransform<TSwiftJoinDeliveryFunction, TSwiftJoinDeliveryParameters>("gate");
    return NYT::NFlow::NCompanionServer::RunCompanionMain(argc, argv, std::move(pipeline));
}
