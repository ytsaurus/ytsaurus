#include <yt/yt/flow/library/cpp/common/input_context.h>
#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>

#include <yt/yt/flow/library/cpp/process_function/host/runtime_init_context.h>

#include <yt/yt/flow/library/cpp/process_function/testing/entity_builders.h>
#include <yt/yt/flow/library/cpp/process_function/testing/recording_output_collector.h>
#include <yt/yt/flow/library/cpp/process_function/testing/test_runtime_context.h>

#include <yt/yt/flow/library/cpp/tables/unittests/mock/key_states.h>
#include <yt/yt/flow/library/cpp/tables/unittests/mock/partition_states.h>

#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/unittests/mock/transaction.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NFlow {
namespace {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NTesting;

////////////////////////////////////////////////////////////////////////////////

const auto MasterKey = MakeKey<ui64>(1000);
const auto FirstInheritedKey = MakeKey<ui64>(1001);
const auto SecondInheritedKey = MakeKey<ui64>(1002);
const TSystemTimestamp FlushDeadline(50);
const TStreamId FlushStreamId("flush");
const TStreamId OutputStreamId("output");

struct TPendingCounts
    : public NYTree::TYsonStructLite
{
    i64 Count = 0;
    ui64 Deadline = 0;

    bool operator==(const TPendingCounts& other) const
    {
        return Count == other.Count && Deadline == other.Deadline;
    }

    REGISTER_YSON_STRUCT_LITE(TPendingCounts);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("count", &TThis::Count)
            .Default(0);
        registrar.Parameter("deadline", &TThis::Deadline)
            .Default(0);
    }
};

class TManualPreloadBatchFunction
    : public IBatchProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& context) override
    {
        context->AsPartition()->InitClient(Routing_, "routing");
        context->InitClient(Pending_, "pending", {.AutoPreload = false});
    }

    void Process(
        const IInputContextPtr& input,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& /*context*/) override
    {
        auto masterKey = MakeKey(*Routing_);
        THashSet<TKey> keys{masterKey};
        for (const auto& timer : input->GetTimers()) {
            if (timer->StreamId == FlushStreamId) {
                keys.insert(timer->Key);
            }
        }
        WaitFor(Pending_.PreloadKeyStates(keys))
            .ThrowOnError();

        auto master = Pending_.GetState(masterKey);
        master->Count += std::ssize(input->GetMessages());
        TInputTimerConstPtr masterFlush;
        for (const auto& timer : input->GetTimers()) {
            if (timer->StreamId != FlushStreamId) {
                continue;
            }

            auto state = Pending_.GetState(timer->Key);
            if (state.IsEmpty() || state->Deadline != timer->TriggerTimestamp.Underlying()) {
                continue;
            }

            if (timer->Key == masterKey) {
                masterFlush = timer;
            } else {
                master->Count += state->Count;
                state.Clear();
            }
        }

        if (masterFlush && master->Count > 0) {
            auto schema = New<TTableSchema>(std::vector{TColumnSchema("count", EValueType::Int64)});
            TMessageBuilder builder(OutputStreamId, schema);
            builder.Payload().Set(master->Count, "count");
            auto collector = output->SetParents(/*messages*/ {}, {masterFlush}, /*visits*/ {});
            collector->AddMessage(builder.Finish());
            master->Count = 0;
            master->Deadline += 10;
            collector->AddTimer(TSystemTimestamp(master->Deadline));
        }
    }

private:
    TMutableStateClient<ui64> Routing_;
    TMutableStateKeyClient<TPendingCounts> Pending_;
};

class TRecordingPendingTable
    : public NTables::TInMemoryKeyStates
{
public:
    THashMap<TStateName, std::vector<TKey>> RequestedKeys;

    TFuture<THashMap<TTableKey, NYsonSerializer::TStatePtr>> Lookup(
        THashSet<TTableKey> keys,
        std::optional<std::string> tag) override
    {
        for (const auto& key : keys) {
            RequestedKeys[key.Name].push_back(key.Key);
        }
        return TInMemoryKeyStates::Lookup(std::move(keys), std::move(tag));
    }

    void Write(
        NApi::IDynamicTableTransactionPtr transaction,
        const THashMap<TTableKey, NYsonSerializer::TStateMutation>& mutations,
        std::optional<std::string> tag) override
    {
        // Publish the mutations only after the same epoch transaction succeeds.
        auto* epochTransaction = dynamic_cast<IRetryableTransaction*>(transaction.Get());

        YT_VERIFY(epochTransaction);

        epochTransaction->SubscribeOnAttemptResult(BIND([
            this,
            this_ = MakeStrong(this),
            mutations,
            tag = std::move(tag)
        ] (const TCommitAttemptResult& result) {
            if (result.CommitResult.IsOK()) {
                TInMemoryKeyStates::Write(nullptr, mutations, tag);
            }
        }));
    }
};

class TManualKeyedStatePreloadTest
    : public ::testing::Test
{
protected:
    struct TJob
    {
        TJobStateManagerPtr Manager;
        IRuntimeInitContextPtr InitContext;
    };

    const TIntrusivePtr<TRecordingPendingTable> Table_ = New<TRecordingPendingTable>();
    const TJobStateManagerContextPtr ManagerContext_ = New<TJobStateManagerContext>();
    std::vector<TRecordingOutputCollector::TRecordedMessage> CommittedMessages_;
    std::vector<TRecordingOutputCollector::TRecordedTimer> CommittedTimers_;

    void SetUp() override
    {
        ManagerContext_->ComputationId = TComputationId("manual-preload");
        ManagerContext_->PartitionId = TPartitionId(TGuid::Create());
        ManagerContext_->KeySchema = DefaultTestKeySchema();
        ManagerContext_->KeyStates = Table_;
        ManagerContext_->PartitionStates = New<NTables::TInMemoryPartitionStates>();
    }

    TJob StartJob()
    {
        auto manager = New<TJobStateManager>(ManagerContext_, /*dynamicContext*/ nullptr);
        auto context = New<TRuntimeInitContext>(
            manager->CreateContext(),
            manager,
            ManagerContext_->ComputationId,
            ManagerContext_->PartitionId);
        return {std::move(manager), std::move(context)};
    }

    void SeedPending()
    {
        auto job = StartJob();
        auto routing = WaitFor(job.InitContext->AsPartition()->CreateMutableStateClient<ui64>("routing"))
            .ValueOrThrow();
        *routing = 1000;

        auto pending = WaitFor(job.InitContext->CreateMutableStateKeyClient<TPendingCounts>("pending"))
            .ValueOrThrow();
        auto input = New<TInputContext>(
            std::vector<TInputMessageConstPtr>{},
            std::vector{
                MakeTestTimer(MasterKey, FlushDeadline),
                MakeTestTimer(FirstInheritedKey, FlushDeadline),
                MakeTestTimer(SecondInheritedKey, FlushDeadline),
            });
        EXPECT_TRUE(job.Manager->HasPreloadCallbacks());
        WaitFor(job.Manager->PreloadKeyStates(input))
            .ThrowOnError();
        pending.GetState(MasterKey)->Count = 7;
        pending.GetState(FirstInheritedKey)->Count = 11;
        pending.GetState(SecondInheritedKey)->Count = 13;
        for (const auto& timer : input->GetTimers()) {
            pending.GetState(timer->Key)->Deadline = FlushDeadline.Underlying();
        }
        Commit(job.Manager, New<TRecordingOutputCollector>());
        Table_->RequestedKeys.clear();
    }

    void RunEpoch(const TJob& job, const IInputContextPtr& input)
    {
        auto function = New<TManualPreloadBatchFunction>();
        function->Init(job.InitContext);
        if (job.Manager->HasPreloadCallbacks()) {
            WaitFor(job.Manager->PreloadKeyStates(input))
                .ThrowOnError();
        }

        auto output = New<TRecordingOutputCollector>();
        function->Process(input, output, TTestRuntimeContextBuilder().Build());
        Commit(job.Manager, output);
    }

    void Commit(const TJobStateManagerPtr& manager, const TIntrusivePtr<TRecordingOutputCollector>& output)
    {
        using namespace NApi;

        auto transaction = CreateRetryableTransaction();
        transaction->SubscribeOnAttemptResult(BIND([this, output] (const TCommitAttemptResult& result) {
            if (result.CommitResult.IsOK()) {
                const auto& messages = output->GetMessages();
                CommittedMessages_.insert(CommittedMessages_.end(), messages.begin(), messages.end());
                const auto& timers = output->GetTimers();
                CommittedTimers_.insert(CommittedTimers_.end(), timers.begin(), timers.end());
            }
        }));
        manager->Sync(transaction);

        auto underlying = New<TMockTransaction>();
        EXPECT_CALL(*underlying, Commit(::testing::_))
            .WillOnce(::testing::Return(MakeFuture(TTransactionCommitResult{})));
        transaction->DoAttempt(underlying);
        auto result = WaitFor(underlying->Commit({}));
        result.ThrowOnError();
        transaction->OnAttemptResult({underlying, std::move(result)});
    }

    TPendingCounts Reload(const TKey& key)
    {
        auto job = StartJob();
        auto pending = WaitFor(job.InitContext->CreateMutableStateKeyClient<TPendingCounts>("pending", {.AutoPreload = false}))
            .ValueOrThrow();
        EXPECT_FALSE(job.Manager->HasPreloadCallbacks());
        WaitFor(pending.PreloadKeyStates(THashSet<TKey>{key}))
            .ThrowOnError();
        return *pending.GetState(key);
    }

    bool HasCommittedPendingRow(const TKey& key)
    {
        NTables::IKeyStates::TTableKeyFilter filter{
            .ComputationId = ManagerContext_->ComputationId,
            .ExactKey = key,
            .Name = "/pending",
        };
        auto rows = WaitFor(Table_->ListAll(std::move(filter)))
            .ValueOrThrow();
        return !rows.empty();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TLegacyProviderJobContext
    : public TJobInitContext
{
public:
    TLegacyProviderJobContext(TJobStateManagerPtr manager, TStateName prefix = {})
        : TJobInitContext(manager, std::move(prefix))
        , Manager_(std::move(manager))
    { }

    IJobInitContextPtr WithPrefix(TStringBuf prefix) const override
    {
        return New<TLegacyProviderJobContext>(Manager_, ExtendStateNamePrefix(GetPrefix(), prefix));
    }

    TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProvider(
        std::function<IStateHolderPtr()> /*ctor*/) const override
    {
        return MakeFuture<IMutableStateKeyProviderPtr>(TError("Legacy job provider selected for %v", GetPrefix()));
    }

private:
    const TJobStateManagerPtr Manager_;
};

class TLegacyProviderRuntimeContext
    : public TRuntimeInitContext
{
public:
    TLegacyProviderRuntimeContext(TJobStateManagerPtr manager, IJobInitContextPtr underlying)
        : TRuntimeInitContext(underlying, manager, TComputationId("manual-preload"), TPartitionId{})
        , Manager_(std::move(manager))
        , Underlying_(std::move(underlying))
    { }

    IRuntimeInitContextPtr WithPrefix(TStringBuf prefix) const override
    {
        return New<TLegacyProviderRuntimeContext>(Manager_, Underlying_->WithPrefix(prefix));
    }

    TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProvider(
        std::function<IStateHolderPtr()> /*ctor*/) const override
    {
        return MakeFuture<IMutableStateKeyProviderPtr>(TError("Legacy runtime provider selected for %v", GetPrefix()));
    }

private:
    const TJobStateManagerPtr Manager_;
    const IJobInitContextPtr Underlying_;
};

template <class TInitContext>
void ExpectLegacyProviderDispatch(
    const TIntrusivePtr<TInitContext>& context,
    const TJobStateManagerPtr& manager,
    TStringBuf providerKind)
{
    TMutableStateKeyClient<i64> client;
    EXPECT_THROW_WITH_SUBSTRING(
        context->InitClient(client, "implicit"),
        Format("Legacy %v provider selected for /implicit", providerKind));
    EXPECT_THROW_WITH_SUBSTRING(
        context->InitClient(client, "explicit", {.AutoPreload = true}),
        Format("Legacy %v provider selected for /explicit", providerKind));
    EXPECT_THROW_WITH_SUBSTRING(
        context->WithPrefix("prefixed")->InitClient(client),
        Format("Legacy %v provider selected for /prefixed", providerKind));
    EXPECT_THROW_WITH_SUBSTRING(
        context->WithPrefix("prefixed")->InitClient(client, "explicit", {.AutoPreload = true}),
        Format("Legacy %v provider selected for /prefixed/explicit", providerKind));

    context->InitClient(client, "manual", {.AutoPreload = false});
    EXPECT_TRUE(client.IsInitialized());
    EXPECT_FALSE(manager->HasPreloadCallbacks());
}

TEST_F(TManualKeyedStatePreloadTest, InvalidStateNameReturnsFailedFuture)
{
    auto job = StartJob();
    auto futureJob = job.Manager->CreateContext()->CreateMutableStateKeyClient<i64>("bad/", {.AutoPreload = false});
    auto futureRuntime = job.InitContext->CreateMutableStateKeyClient<i64>("bad/", {.AutoPreload = false});

    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(futureJob)
            .ThrowOnError(),
        "State name ends with '/'");
    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(futureRuntime)
            .ThrowOnError(),
        "State name ends with '/'");
}

TEST_F(TManualKeyedStatePreloadTest, JobAutomaticRegistrationUsesLegacyProviderOverride)
{
    auto job = StartJob();
    ExpectLegacyProviderDispatch(New<TLegacyProviderJobContext>(job.Manager), job.Manager, "job");
}

TEST_F(TManualKeyedStatePreloadTest, RuntimeAutomaticRegistrationUsesLegacyProviderOverride)
{
    auto job = StartJob();
    ExpectLegacyProviderDispatch(
        New<TLegacyProviderRuntimeContext>(job.Manager, job.Manager->CreateContext()),
        job.Manager,
        "runtime");
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TManualKeyedStatePreloadTest, ColdBatchPreloadsOnlyMasterAndInheritedKeysForPending)
{
    SeedPending();
    auto job = StartJob();
    auto control = WaitFor(job.InitContext->CreateMutableStateKeyClient<i64>("control"))
        .ValueOrThrow();

    std::vector<TInputMessageConstPtr> messages;
    auto schema = New<TTableSchema>();
    for (int hash = 0; hash < 1000; ++hash) {
        messages.push_back(MakeTestMessage(TStreamId("input"), MakeKey<ui64>(hash), schema));
    }
    messages.push_back(MakeTestMessage(TStreamId("input"), MakeKey<ui64>(999), schema));

    auto input = New<TInputContext>(
        std::move(messages),
        std::vector{
            MakeTestTimer(FirstInheritedKey, FlushDeadline, DefaultTestKeySchema(), FlushStreamId),
            MakeTestTimer(SecondInheritedKey, FlushDeadline, DefaultTestKeySchema(), FlushStreamId),
        });
    RunEpoch(job, input);

    EXPECT_THAT(Table_->RequestedKeys["/pending"],
        ::testing::UnorderedElementsAre(MasterKey, FirstInheritedKey, SecondInheritedKey));
    auto controlKeys = ExtractKeys(input);
    EXPECT_EQ(controlKeys.size(), 1002u);
    EXPECT_THAT(Table_->RequestedKeys["/control"], ::testing::UnorderedElementsAreArray(controlKeys));
    EXPECT_EQ(Reload(MasterKey).Count, 1032);
    EXPECT_FALSE(HasCommittedPendingRow(FirstInheritedKey));
    EXPECT_FALSE(HasCommittedPendingRow(SecondInheritedKey));
}

TEST_F(TManualKeyedStatePreloadTest, TimerOnlyAdoptionThenMasterFlush)
{
    SeedPending();

    const auto timer = [&] (const TKey& key, TSystemTimestamp timestamp) {
        return MakeTestTimer(key, timestamp, DefaultTestKeySchema(), FlushStreamId);
    };
    auto adoptionInput = New<TInputContext>(
        std::vector<TInputMessageConstPtr>{},
        std::vector{
            timer(FirstInheritedKey, FlushDeadline),
            timer(SecondInheritedKey, TSystemTimestamp(40)),
        });
    RunEpoch(StartJob(), adoptionInput);

    EXPECT_TRUE(CommittedMessages_.empty());
    EXPECT_TRUE(CommittedTimers_.empty());
    EXPECT_EQ(Reload(MasterKey).Count, 18);
    EXPECT_FALSE(HasCommittedPendingRow(FirstInheritedKey));
    EXPECT_TRUE(HasCommittedPendingRow(SecondInheritedKey));
    EXPECT_EQ(Reload(SecondInheritedKey).Count, 13);
    EXPECT_EQ(Reload(SecondInheritedKey).Deadline, FlushDeadline.Underlying());

    // Even when the master timer comes first, its flush must include the inherited counts.
    auto flushInput = New<TInputContext>(
        std::vector<TInputMessageConstPtr>{},
        std::vector{timer(MasterKey, FlushDeadline), timer(SecondInheritedKey, FlushDeadline)});
    RunEpoch(StartJob(), flushInput);

    EXPECT_FALSE(HasCommittedPendingRow(SecondInheritedKey));
    EXPECT_EQ(Reload(MasterKey).Count, 0);
    EXPECT_EQ(Reload(MasterKey).Deadline, 60u);
    ASSERT_EQ(CommittedMessages_.size(), 1u);
    EXPECT_EQ(GetColumnValue<i64>(CommittedMessages_.front().Message, "count"), 31);
    ASSERT_EQ(CommittedTimers_.size(), 1u);
    EXPECT_EQ(CommittedTimers_.front().TriggerTimestamp, TSystemTimestamp(60));

    RunEpoch(StartJob(), flushInput);
    EXPECT_EQ(CommittedMessages_.size(), 1u);
    EXPECT_EQ(CommittedTimers_.size(), 1u);
    EXPECT_FALSE(HasCommittedPendingRow(SecondInheritedKey));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
