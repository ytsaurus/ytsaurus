#include "computation_test_harness.h"

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/process_function/host/computation.h>
#include <yt/yt/flow/library/cpp/process_function/host/swift_stable_batch_source_computation.h>

#include <yt/yt/flow/library/cpp/connectors/common/ordered_source_base.h>
#include <yt/yt/flow/library/cpp/connectors/common/source_controller_base.h>

#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>

#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/runtime_context.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/transaction_client/helpers.h>

#include <yt/yt/client/unittests/mock/timestamp_provider.h>
#include <yt/yt/client/unittests/mock/transaction.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/ytree/ephemeral_node_factory.h>

#include <util/system/type_name.h>

namespace NYT::NFlow {
namespace {

using namespace NComputationTesting;
using namespace NApi;
using namespace NConcurrency;
using namespace NTransactionClient;
using namespace testing;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

class TOutputTimestampProcessFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto builder = context->MakeOutputMessageBuilder();
        builder.Payload().SetValue(MakeUnversionedUint64Value(context->GetOutputSystemTimestamp().Underlying()), "output_system_timestamp");
        output->AddMessage(builder.Finish());
    }
};

YT_FLOW_DEFINE_PROCESS_FUNCTION(TOutputTimestampProcessFunction);

TEST(TOutputSystemTimestampComputationTest, TransformGetterMatchesPublishedMessage)
{
    auto spec = New<TComputationSpec>();
    spec->ComputationClassName = TypeName<TProcessFunctionComputation>();
    spec->ProcessingFunction = TypeName<TOutputTimestampProcessFunction>();
    spec->InputStreamIds.insert(TStreamId("input"));
    spec->OutputStreamIds.insert(TStreamId("output"));
    spec->StreamsDependency[TStreamId("output")] = {TStreamId("input")};

    int outputCount = 0;
    bool inputSent = false;
    auto error = RunComputation(
        {
            .Spec = spec,
            .OutputSchema = New<TTableSchema>(std::vector{TColumnSchema("output_system_timestamp", EValueType::Uint64)}),
            .GetNextBatch = [&] {
                THROW_ERROR_EXCEPTION_IF(std::exchange(inputSent, true), "Output was not published");

                return std::vector{MakeTestInputMessage(TStreamId("input"), TMessageId("input-1"), {})};
            },
            .OnRegisterOutputMessages = [&] (std::span<const TOutputMessageConstPtr> messages) {
                for (const auto& message : messages) {
                    ++outputCount;
                    EXPECT_GT(message->SystemTimestamp, ZeroSystemTimestamp);
                    EXPECT_EQ(GetColumnValue<ui64>(*message, "output_system_timestamp"), message->SystemTimestamp.Underlying());
                }

                THROW_ERROR_EXCEPTION("Test finished");
            },
        },
        [] (TComputationContextPtr context, TDynamicComputationContextPtr dynamicContext) {
            return New<TProcessFunctionComputation>(std::move(context), std::move(dynamicContext));
        });

    EXPECT_THAT(ToString(error), testing::HasSubstr("Test finished"));
    EXPECT_EQ(outputCount, 1);
}

////////////////////////////////////////////////////////////////////////////////

class TTimestampSourceController
    : public TSourceControllerBase
{
public:
    using TSourceControllerBase::TSourceControllerBase;

    std::optional<THashMap<TKey, NYTree::IMapNodePtr>> ListKeys() override
    {
        return {};
    }
};

class TTimestampSource
    : public TIntegerOffsetOrderedSourceBase
{
public:
    using TSourceController = TTimestampSourceController;

    static constexpr bool ReplayStable = true;

    TTimestampSource(TSourceContextPtr context, TDynamicSourceContextPtr dynamicContext)
        : TIntegerOffsetOrderedSourceBase(WithSourceClock(std::move(context)), std::move(dynamicContext))
    {
        UpdatePartitionInfo({.CommittedOffsetExclusive = IntToOffset(0)});
    }

private:
    TFuture<std::vector<TRecord>> DoReadNextBatch(
        const TMessageBatcherSettingsPtr& /*settings*/,
        TOffset nextOffset,
        std::optional<TOffset> /*offsetLimitExclusive*/) override
    {
        if (OffsetToInt(nextOffset) != 0) {
            return MakeFuture<std::vector<TRecord>>(TError("Test finished"));
        }

        TPayloadBuilder builder(New<TTableSchema>());
        return MakeFuture(std::vector<TRecord>{{
            .Offset = nextOffset,
            .WriteTimestamp = TSystemTimestamp(1),
            .CreateTimestamp = TSystemTimestamp(1),
            .Payloads = {builder.Finish()},
            .PayloadSchema = builder.GetSchema(),
        }});
    }

    void DoReportPersistedOffset(TOffset /*offsetExclusive*/) override
    { }

    static TSourceContextPtr WithSourceClock(TSourceContextPtr context)
    {
        // Control the computation clock independently of the source's record-ID clock.
        context->TimeProvider = New<TFakeTimeProvider>();
        return context;
    }
};

YT_FLOW_DEFINE_SOURCE(TTimestampSource);

struct TSwiftTimestampProbe
{
    IInvokerPtr Invoker;
    TPromise<TTimestamp> Clock = NewPromise<TTimestamp>();
    bool HoldClock = false;
    bool ProcessEntered = false;
    int SyncCalls = 0;
    int PublishedMessages = 0;
    TSystemTimestamp Timestamp;
};

class TSwiftTimestampFunction
    : public IBatchProcessFunction
    , public ISyncProcessFunction
{
public:
    std::shared_ptr<TSwiftTimestampProbe> Probe;

    void Process(
        const IInputContextPtr& /*input*/,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        Probe->ProcessEntered = true;
        EXPECT_FALSE(Probe->Clock.IsSet());
        Probe->Timestamp = context->GetOutputSystemTimestamp();
        EXPECT_TRUE(Probe->Clock.IsSet());
        EXPECT_EQ(Probe->Timestamp, TSystemTimestamp(UnixTimeFromTimestamp(TTimestamp(2ULL << 32))));
        EXPECT_EQ(Probe->Timestamp, context->GetOutputSystemTimestamp());
        auto builder = context->MakeOutputMessageBuilder();
        builder.Payload().Set<ui64>(Probe->Timestamp.Underlying(), "output_system_timestamp");
        output->AddMessage(builder.Finish());
    }

    void Sync(const IRetryableTransactionPtr& transaction, const IRuntimeContextPtr& context) override
    {
        EXPECT_THROW_WITH_SUBSTRING(context->GetOutputSystemTimestamp(), "unavailable");
        ++Probe->SyncCalls;
        auto nameTable = New<TNameTable>();
        auto valueId = nameTable->GetIdOrRegisterName("timestamp");
        auto buffer = New<TRowBuffer>();
        auto row = buffer->AllocateUnversioned(1);
        row[0] = MakeUnversionedUint64Value(Probe->Timestamp.Underlying(), valueId);
        transaction->WriteRows("//user-timestamps", nameTable, MakeSharedRange(std::vector<TUnversionedRow>{row}, buffer));
    }
};

YT_FLOW_DEFINE_PROCESS_FUNCTION(TSwiftTimestampFunction);

class TSwiftTimestampComputation
    : public TSwiftStableBatchSourceComputation
{
public:
    using TSwiftStableBatchSourceComputation::TSwiftStableBatchSourceComputation;
    std::shared_ptr<TSwiftTimestampProbe> Probe;

    void DoInit(IJobInitContextPtr context) override
    {
        TSwiftStableBatchSourceComputation::DoInit(std::move(context));
        DynamicPointerCast<TSwiftTimestampFunction>(Function_)->Probe = Probe;
        Probe->HoldClock = true;
    }
};

YT_FLOW_DEFINE_COMPUTATION(TSwiftTimestampComputation);

TEST(TOutputSystemTimestampComputationTest, SwiftLoopIsLazyAndSyncWritesFollowEpochOutcome)
{
    for (bool abortEpoch : {false, true}) {
        SCOPED_TRACE(abortEpoch);
        auto probe = std::make_shared<TSwiftTimestampProbe>();
        auto clock = New<NiceMock<TMockTimestampProvider>>();
        ui64 nextTimestamp = 1ULL << 32;
        ON_CALL(*clock, GenerateTimestamps(_, _)).WillByDefault([&] (auto, auto) {
            if (!probe->HoldClock) {
                return MakeFuture(TTimestamp(nextTimestamp++));
            }

            probe->Invoker->Invoke(BIND([probe] {
                // An eager wait before Process yields here and fails this assertion instead of hanging.
                EXPECT_TRUE(probe->ProcessEntered);
                probe->Clock.TrySet(TTimestamp(2ULL << 32));
            }));
            return probe->Clock.ToFuture();
        });

        auto transaction = New<NiceMock<TMockTransaction>>();
        transaction->StartTimestamp = TTimestamp(1);
        std::vector<ui64> staged;
        std::vector<ui64> committed;
        int userCommitAttempts = 0;
        bool stateWritten = false;
        ON_CALL(*transaction, WriteRows(_, _, _, _, _)).WillByDefault([&] (const auto& path, auto, const auto& rows, const auto&, auto) {
            if (path == "//user-timestamps") {
                for (const auto& row : rows) {
                    staged.push_back(row[0].Data.Uint64);
                }
            } else if (path.find("state") != std::string::npos) {
                stateWritten = true;
            }
        });
        ON_CALL(*transaction, ModifyRows(_, _, _, _)).WillByDefault([&] (const auto& path, auto, const auto&, const auto&) {
            stateWritten |= path.find("state") != std::string::npos;
        });
        ON_CALL(*transaction, Commit(_)).WillByDefault([&] (const auto&) {
            if (!staged.empty()) {
                ++userCommitAttempts;
                EXPECT_TRUE(stateWritten);
                if (abortEpoch) {
                    staged.clear();
                    return MakeFuture<TTransactionCommitResult>(TError("Reader epoch aborted"));
                }

                committed.insert(committed.end(), staged.begin(), staged.end());
                staged.clear();
            }

            stateWritten = false;
            return MakeFuture(TTransactionCommitResult{});
        });

        auto spec = New<TComputationSpec>();
        spec->ComputationClassName = TypeName<TSwiftTimestampComputation>();
        spec->ProcessingFunction = TypeName<TSwiftTimestampFunction>();
        spec->OutputStreamIds.insert(TStreamId("output"));
        spec->StreamsDependency[TStreamId("output")] = {TStreamId("input")};
        auto sourceSpec = New<TSourceSpec>();
        sourceSpec->SourceClassName = TypeName<TTimestampSource>();
        spec->SourceStreams[TStreamId("input")] = sourceSpec;
        auto error = RunComputation(
            {
                .Spec = spec,
                .OutputSchema = New<TTableSchema>(std::vector{TColumnSchema("output_system_timestamp", EValueType::Uint64)}),
                .Transaction = transaction,
                .TimestampProvider = clock,
                .OnRegisterOutputMessages = [probe] (auto messages) {
                    for (const auto& message : messages) {
                        ++probe->PublishedMessages;
                        EXPECT_GT(message->SystemTimestamp, ZeroSystemTimestamp);
                        EXPECT_EQ(GetColumnValue<ui64>(*message, "output_system_timestamp"), message->SystemTimestamp.Underlying());
                    }
                },
            },
            [probe] (TComputationContextPtr context, TDynamicComputationContextPtr dynamicContext) {
                probe->Invoker = context->SerializedInvoker;
                context->Partition->SourceKey = MakeUniversalPartitionKey(TStreamId("input"), MakeKey<ui64>(7));
                dynamicContext->DynamicPartitionSpec->ActiveSource = NYTree::GetEphemeralNodeFactory()->CreateMap();
                auto computation = New<TSwiftTimestampComputation>(std::move(context), std::move(dynamicContext));
                computation->Probe = probe;
                return computation;
            });
        EXPECT_THAT(ToString(error), HasSubstr(abortEpoch ? "Reader epoch aborted" : "Test finished"));
        EXPECT_TRUE(probe->ProcessEntered);
        EXPECT_EQ(probe->SyncCalls, 1);
        EXPECT_EQ(probe->PublishedMessages, 1);
        EXPECT_EQ(userCommitAttempts, 1);
        if (abortEpoch) {
            EXPECT_TRUE(committed.empty());
        } else {
            EXPECT_THAT(committed, ElementsAre(probe->Timestamp.Underlying()));
        }
    }
}

} // namespace
} // namespace NYT::NFlow
