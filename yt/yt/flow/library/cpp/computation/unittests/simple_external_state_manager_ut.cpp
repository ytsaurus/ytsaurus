#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/payload.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/state.h>
#include <yt/yt/flow/library/cpp/common/state_cache.h>

#include <yt/yt/flow/library/cpp/computation/external_state_timestamp.h>
#include <yt/yt/flow/library/cpp/computation/simple_external_state_manager.h>

#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/api/rowset.h>
#include <yt/yt/client/cache/cache.h>

#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/library/query/base/query_preparer.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <limits>

namespace NYT::NFlow {
namespace {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;

using ::testing::_;

////////////////////////////////////////////////////////////////////////////////

class TFixedClientsCache
    : public NClient::NCache::IClientsCache
{
public:
    explicit TFixedClientsCache(NApi::IClientPtr client)
        : Client_(std::move(client))
    { }

    NApi::IClientPtr GetClient(TStringBuf /*clusterUrl*/) override
    {
        return Client_;
    }

private:
    const NApi::IClientPtr Client_;
};

////////////////////////////////////////////////////////////////////////////////

//! Records the modifications the manager stages.
class TFakeRetryableTransaction
    : public IRetryableTransaction
{
public:
    struct TStagedModification
    {
        NYPath::TYPath Path;
        TNameTablePtr NameTable;
        TSharedRange<NApi::TRowModification> Modifications;
    };

    std::vector<TStagedModification> Staged;

    void ModifyRows(
        const NYPath::TYPath& path,
        TNameTablePtr nameTable,
        TSharedRange<NApi::TRowModification> modifications,
        const NApi::TModifyRowsOptions& /*options*/) override
    {
        Staged.push_back({path, std::move(nameTable), std::move(modifications)});
    }

    void WriteRows(
        const NYPath::TYPath& /*path*/,
        TNameTablePtr /*nameTable*/,
        TSharedRange<TUnversionedRow> /*rows*/,
        const NApi::TModifyRowsOptions& /*options*/,
        ELockType /*lockType*/) override
    {
        YT_ABORT();
    }

    void WriteRows(
        const NYPath::TYPath& /*path*/,
        TNameTablePtr /*nameTable*/,
        TSharedRange<TVersionedRow> /*rows*/,
        const NApi::TModifyRowsOptions& /*options*/) override
    {
        YT_ABORT();
    }

    void DeleteRows(
        const NYPath::TYPath& /*path*/,
        TNameTablePtr /*nameTable*/,
        TSharedRange<TLegacyKey> /*keys*/,
        const NApi::TModifyRowsOptions& /*options*/) override
    {
        YT_ABORT();
    }

    void LockRows(
        const NYPath::TYPath& /*path*/,
        TNameTablePtr /*nameTable*/,
        TSharedRange<TLegacyKey> /*keys*/,
        TLockMask /*lockMask*/) override
    {
        YT_ABORT();
    }

    void LockRows(
        const NYPath::TYPath& /*path*/,
        TNameTablePtr /*nameTable*/,
        TSharedRange<TLegacyKey> /*keys*/,
        ELockType /*lockType*/) override
    {
        YT_ABORT();
    }

    void LockRows(
        const NYPath::TYPath& /*path*/,
        TNameTablePtr /*nameTable*/,
        TSharedRange<TLegacyKey> /*keys*/,
        const std::vector<std::string>& /*locks*/,
        ELockType /*lockType*/) override
    {
        YT_ABORT();
    }

    void Apply(TCallback<void(const NApi::ITransactionPtr&)> /*transactionWriter*/) override
    {
        YT_ABORT();
    }

    void DoAttempt(const NApi::ITransactionPtr& /*transaction*/) override
    {
        YT_ABORT();
    }

    bool IsEmpty() override
    {
        return Staged.empty();
    }

    void SubscribeOnAttemptResult(TOnAttemptResultCallback /*callback*/) override
    { }

    void OnAttemptResult(const TCommitAttemptResult& /*result*/) override
    { }
};

////////////////////////////////////////////////////////////////////////////////

class TSimpleExternalStateManagerTest
    : public ::testing::Test
{
protected:
    const TActionQueuePtr Queue_ = New<TActionQueue>("SimpleExternalStateManagerTest");
    const TIntrusivePtr<NApi::TMockClient> Client_ = New<NApi::TMockClient>();
    const TTableSchemaPtr KeySchema_ = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("hash", EValueType::Uint64, ESortOrder::Ascending),
        TColumnSchema("key", EValueType::String, ESortOrder::Ascending),
    });
    const TTableSchemaPtr TableSchema_ = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("hash", EValueType::Uint64, ESortOrder::Ascending),
        TColumnSchema("key", EValueType::String, ESortOrder::Ascending),
        TColumnSchema("payload", EValueType::String),
        TColumnSchema("updated_at", EValueType::Uint64),
    });

    TExternalStateTimestampSpecPtr Timestamp_;

    //! Key words of every LookupRows call, in call order.
    std::vector<std::vector<std::string>> LookedUp_;

    //! The state cache must be built on a serialized invoker, hence construction on the queue.
    TSimpleExternalStateManagerPtr MakeManager()
    {
        return WaitFor(BIND(&TSimpleExternalStateManagerTest::DoMakeManager, this)
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ValueOrThrow();
    }

    template <class TContext>
    TIntrusivePtr<TContext> MakeContext()
    {
        auto context = New<TContext>();
        context->KeySchema = KeySchema_;
        context->ClientsCache = New<TFixedClientsCache>(Client_);
        context->SerializedInvoker = Queue_->GetInvoker();
        context->StatusProfiler = CreateSyncStatusProfiler();
        context->PipelinePath = NYPath::TRichYPath("//pipeline");
        context->PipelinePath.SetCluster("test");
        context->Logger = NLogging::TLogger("Test");
        context->StateCache = New<TStateCache>(New<TDynamicStateCacheSpec>(), NProfiling::TProfiler{})
            ->WithJob(TJobId(TGuid::Create()), NProfiling::TProfiler{})
            ->WithName("state");
        return context;
    }

    TSimpleExternalStateManagerPtr DoMakeManager()
    {
        auto context = MakeContext<TExternalStateManagerContext>();
        auto spec = New<TExternalStateManagerSpec>();
        spec->ExternalStateManagerClassName = "NYT::NFlow::TSimpleExternalStateManager";
        spec->Timestamp = Timestamp_;
        spec->Parameters = BuildYsonNodeFluently()
            .BeginMap()
            .Item("path")
            .Value("<cluster=test>//table")
            .EndMap()
            ->AsMap();
        context->ExternalStateManagerSpec = std::move(spec);

        auto dynamicContext = New<TDynamicExternalStateManagerContext>();
        dynamicContext->DynamicExternalStateManagerSpec = New<TDynamicExternalStateManagerSpec>();

        return New<TSimpleExternalStateManager>(std::move(context), std::move(dynamicContext));
    }

    //! Serves every lookup with one stored row per key, payload "p:<key>", recording the
    //! requested keys.
    void ExpectLookups(int times)
    {
        EXPECT_CALL(*Client_, LookupRows(NYPath::TYPath("//table"), _, _, _))
            .Times(times)
            .WillRepeatedly([this] (
                const NYPath::TYPath& /*path*/,
                TNameTablePtr /*nameTable*/,
                const TSharedRange<TLegacyKey>& keys,
                const NApi::TLookupRowsOptions& /*options*/) {
                std::vector<std::string> words;
                auto owningRows = std::make_shared<std::vector<TUnversionedOwningRow>>();
                std::vector<TUnversionedRow> rows;
                for (const auto& lookupKey : keys) {
                    auto hash = lookupKey[0].Data.Uint64;
                    auto word = std::string(lookupKey[1].AsStringBuf());
                    words.push_back(word);
                    TUnversionedOwningRowBuilder builder;
                    builder.AddValue(MakeUnversionedUint64Value(hash, 0));
                    builder.AddValue(MakeUnversionedStringValue(word, 1));
                    builder.AddValue(MakeUnversionedStringValue("p:" + word, 2));
                    builder.AddValue(MakeUnversionedUint64Value(2345, 3));
                    owningRows->push_back(builder.FinishRow());
                    rows.push_back(owningRows->back());
                }
                LookedUp_.push_back(std::move(words));
                NApi::TUnversionedLookupRowsResult result;
                result.Rowset = NApi::CreateRowset(TableSchema_, MakeSharedRange(std::move(rows), std::move(owningRows)));
                return MakeFuture(std::move(result));
            });
    }

    //! No lookup may reach the client.
    void ExpectNoLookups()
    {
        EXPECT_CALL(*Client_, LookupRows(_, _, _, _)).Times(0);
    }

    //! Syncs and asserts the single staged modification is a delete of (|hash|, |word|).
    static void ExpectSingleDelete(
        const TSimpleExternalStateManagerPtr& manager,
        ui64 hash,
        const std::string& word)
    {
        auto transaction = New<TFakeRetryableTransaction>();
        manager->Sync(transaction);

        ASSERT_EQ(std::ssize(transaction->Staged), 1);
        const auto& staged = transaction->Staged[0];
        EXPECT_EQ(staged.Path, "//table");
        ASSERT_EQ(std::ssize(staged.Modifications), 1);
        const auto* deletion = std::get_if<NApi::NRowModifications::TDeleteRow>(&staged.Modifications[0]);
        ASSERT_TRUE(deletion);
        ASSERT_EQ(deletion->Key.GetCount(), 2u);
        EXPECT_EQ(staged.NameTable->GetName(deletion->Key[0].Id), "hash");
        EXPECT_EQ(deletion->Key[0].Data.Uint64, hash);
        EXPECT_EQ(staged.NameTable->GetName(deletion->Key[1].Id), "key");
        EXPECT_EQ(deletion->Key[1].AsStringBuf(), word);
    }

    //! Preload and the lookup continuation need a fiber and a serialized invoker.
    void Preload(const TSimpleExternalStateManagerPtr& manager, THashSet<TKey> keys)
    {
        WaitFor(BIND([manager, keys = std::move(keys)] {
            WaitFor(manager->PreloadKeyStates(keys)).ThrowOnError();
        })
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    static TIntrusivePtr<TStateHolder<TSimpleExternalState>> GetTypedState(
        const TSimpleExternalStateManagerPtr& manager,
        const TKey& key)
    {
        auto state = DynamicPointerCast<TStateHolder<TSimpleExternalState>>(manager->GetState(key));
        YT_VERIFY(state);
        return state;
    }

    static std::string GetPayload(const TSimpleExternalStateManagerPtr& manager, const TKey& key)
    {
        return GetTypedState(manager, key)->Get().GetColumnValue<std::string>("payload");
    }

    static void SetPayload(const TSimpleExternalStateManagerPtr& manager, const TKey& key, const std::string& payload)
    {
        GetTypedState(manager, key)->Get().SetColumnValue("payload", payload);
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST(TExternalStateTimestampTest, ParseToSystemTimestamp)
{
    auto format = ETimestampFormat::Seconds;
    EXPECT_EQ(ParseToSystemTimestamp(MakeUnversionedNullValue(), format), ZeroSystemTimestamp);
    EXPECT_EQ(ParseToSystemTimestamp(MakeUnversionedUint64Value(std::numeric_limits<ui64>::max()), format), InfinitySystemTimestamp);
    format = ETimestampFormat::MilliSeconds;
    EXPECT_EQ(ParseToSystemTimestamp(MakeUnversionedInt64Value(1999), format), TSystemTimestamp(1));
    EXPECT_THROW(ParseToSystemTimestamp(MakeUnversionedInt64Value(-1), format), std::exception);
    EXPECT_THROW(ParseToSystemTimestamp(MakeUnversionedStringValue("1"), format), std::exception);
    format = ETimestampFormat::Microseconds;
    EXPECT_EQ(ParseToSystemTimestamp(MakeUnversionedInt64Value(2'999'999), format), TSystemTimestamp(2));
    EXPECT_EQ(ParseToSystemTimestamp(MakeUnversionedUint64Value(3'000'000), format), TSystemTimestamp(3));
}

TEST(TExternalStateTimestampTest, SetTimestampPreservesOtherColumns)
{
    auto schema = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("data", EValueType::String),
        TColumnSchema("updated_at", EValueType::Int64),
    });
    TPayloadBuilder builder(schema);
    builder.Set(std::string("value"), "data");
    auto spec = New<TExternalStateTimestampSpec>();
    spec->Column = "updated_at";
    spec->Format = ETimestampFormat::Microseconds;
    TSimpleExternalState state(builder.Finish(), schema, spec);
    EXPECT_EQ(state.GetTimestamp(), ZeroSystemTimestamp);
    state.SetTimestamp(TSystemTimestamp(2));
    EXPECT_EQ(state.GetColumnValue<i64>("updated_at"), 2'000'000);
    EXPECT_EQ(state.GetTimestamp(), TSystemTimestamp(2));
    EXPECT_THROW(state.SetTimestamp(InfinitySystemTimestamp), std::exception);
    EXPECT_EQ(state.GetTimestamp(), TSystemTimestamp(2));
    state.SetTimestamp(ZeroSystemTimestamp);
    EXPECT_EQ(state.GetColumn("updated_at").Type, EValueType::Null);
    EXPECT_EQ(state.GetColumnValue<std::string>("data"), "value");
}

TEST(TExternalStateTimestampTest, SetTimestampChecksColumnRange)
{
    auto schema = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("ts", ESimpleLogicalValueType::Uint32),
    });
    auto spec = New<TExternalStateTimestampSpec>();
    spec->Column = "ts";
    spec->Format = ETimestampFormat::MilliSeconds;
    TSimpleExternalState state({}, schema, spec);
    state.SetTimestamp(TSystemTimestamp(4'294'967));
    EXPECT_EQ(state.GetColumnValue<ui64>("ts"), 4'294'967'000u);
    EXPECT_THROW(state.SetTimestamp(TSystemTimestamp(4'294'968)), std::exception);
    EXPECT_EQ(state.GetTimestamp(), TSystemTimestamp(4'294'967));
    TSimpleExternalState unconfigured;
    EXPECT_THROW_WITH_SUBSTRING(unconfigured.SetTimestamp(ZeroSystemTimestamp), "not configured");
}

TEST_F(TSimpleExternalStateManagerTest, ListFiltersTimestampsAndCachesSchema)
{
    Timestamp_ = New<TExternalStateTimestampSpec>();
    Timestamp_->Column = "event-time";
    auto manager = MakeManager();
    auto schema = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("hash", EValueType::Uint64, ESortOrder::Ascending),
        TColumnSchema("key", EValueType::String, ESortOrder::Ascending),
        TColumnSchema("event-time", EValueType::Int64),
    });
    EXPECT_CALL(*Client_, GetNode(NYPath::TYPath("//table/@schema"), _))
        .WillOnce(testing::Return(MakeFuture(NYson::ConvertToYsonString(schema))));
    EXPECT_CALL(*Client_, SelectRows("hash,key,`event-time` FROM [//table] ORDER BY hash,key LIMIT {limit}", _))
        .Times(2)
        .WillRepeatedly([schema] (const auto&, const auto&) {
            return MakeFuture(NApi::TSelectRowsResult{
                .Rowset = NApi::CreateRowset(schema, TSharedRange<TUnversionedRow>{}),
            });
        });
    manager->ValidateTimestampFilter();
    IExternalStateManager::TFilter filter;
    filter.TimestampUpperBound = TSystemTimestamp(10);
    for (int iteration = 0; iteration < 2; ++iteration) {
        WaitFor(manager->List(filter, 2, std::nullopt)).ThrowOnError();
    }
}

TEST_F(TSimpleExternalStateManagerTest, TimestampSchemaReadFailureIsFinal)
{
    Timestamp_ = New<TExternalStateTimestampSpec>();
    Timestamp_->Column = "timestamp";
    auto manager = MakeManager();
    EXPECT_CALL(*Client_, GetNode(NYPath::TYPath("//table/@schema"), _))
        .WillOnce(testing::Return(MakeFuture<NYson::TYsonString>(TError(NYT::EErrorCode::Timeout, "Schema read timed out"))));
    EXPECT_CALL(*Client_, SelectRows(_, _)).Times(0);
    for (int attempt = 0; attempt < 2; ++attempt) {
        EXPECT_THROW_WITH_SUBSTRING(manager->ValidateTimestampFilter(), "Schema read timed out");
    }
}

TEST_F(TSimpleExternalStateManagerTest, TimestampAfterLookupAndCacheHit)
{
    Timestamp_ = New<TExternalStateTimestampSpec>();
    Timestamp_->Column = "updated_at";
    Timestamp_->Format = ETimestampFormat::MilliSeconds;
    auto key = MakeKey(1ul, "k1");
    ExpectLookups(2);

    WaitFor(BIND([&] {
        auto check = [&] (const auto& provider) {
            WaitFor(provider->PreloadKeyStates({key})).ThrowOnError();
            EXPECT_EQ(provider->GetState(key)->GetTimestamp(), TSystemTimestamp(2));
        };
        auto manager = DoMakeManager();
        check(manager);
        manager->Sync(New<TFakeRetryableTransaction>());
        check(manager);

        auto context = MakeContext<TExternalStateJoinerContext>();
        auto spec = New<TExternalStateJoinerSpec>();
        spec->ExternalStateJoinerClassName = "NYT::NFlow::TSimpleExternalStateJoiner";
        spec->JoinOn = New<TStateJoinSpec>();
        spec->Timestamp = Timestamp_;
        spec->Parameters = ConvertTo<IMapNodePtr>(NYson::TYsonStringBuf(R"({path="<cluster=test>//table";})"));
        context->ExternalStateJoinerSpec = std::move(spec);
        auto dynamicContext = New<TDynamicExternalStateJoinerContext>();
        dynamicContext->DynamicExternalStateJoinerSpec = New<TDynamicExternalStateJoinerSpec>();
        dynamicContext->DynamicExternalStateJoinerSpec->Parameters = ConvertTo<IMapNodePtr>(NYson::TYsonStringBuf(R"({cache={ttl="1h";};})"));
        auto joiner = New<TSimpleExternalStateJoiner>(context, dynamicContext);
        check(joiner);
        joiner->Reset();
        check(joiner);
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
}

TEST_F(TSimpleExternalStateManagerTest, FailedTimestampBindingLeavesKeyUnloaded)
{
    Timestamp_ = New<TExternalStateTimestampSpec>();
    Timestamp_->Column = "payload";
    auto manager = MakeManager();
    auto key = MakeKey(1ul, "k1");
    ExpectLookups(2);
    EXPECT_THROW_WITH_SUBSTRING(Preload(manager, {key}), "integer");
    EXPECT_THROW_WITH_SUBSTRING(Preload(manager, {key}), "integer");
}

TEST_F(TSimpleExternalStateManagerTest, ListsKeysWithQuotedColumnNames)
{
    auto schema = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("offer-first", EValueType::Uint64, ESortOrder::Ascending),
        TColumnSchema("part", EValueType::String, ESortOrder::Ascending),
    });
    NSimpleExternalState::TOperator table(schema, Client_, "//tmp/index");
    EXPECT_CALL(*Client_, SelectRows(_, _))
        .WillOnce([&] (const std::string& query, const NApi::TSelectRowsOptions& options) {
            EXPECT_NO_THROW(NQueryClient::ParseSource(query, NQueryClient::EParseMode::Query, options.PlaceholderValues));
            EXPECT_EQ(
                query,
                "`offer-first`,part FROM [//tmp/index] "
                "ORDER BY `offer-first`,part LIMIT {limit}");
            return MakeFuture(NApi::TSelectRowsResult{
                .Rowset = NApi::CreateRowset(schema, MakeSharedRange(std::vector<TUnversionedRow>{})),
            });
        });

    auto result = WaitFor(table.ListKeys(/*lowerKey*/ {}, /*upperKey*/ {}, /*offsetExclusive*/ {}, 10))
        .ValueOrThrow();
    EXPECT_TRUE(result.Keys.empty());
}

TEST_F(TSimpleExternalStateManagerTest, GetStateThrowsWithoutPreload)
{
    auto manager = MakeManager();

    EXPECT_THROW_WITH_SUBSTRING(
        manager->GetState(MakeKey(1ul, "absent")),
        "has no preloaded state for key");
}

TEST_F(TSimpleExternalStateManagerTest, GetStateThrowsForKeyOutsidePreload)
{
    auto manager = MakeManager();
    ExpectLookups(1);

    Preload(manager, {MakeKey(1ul, "k1")});

    EXPECT_EQ(GetPayload(manager, MakeKey(1ul, "k1")), "p:k1");
    EXPECT_THROW_WITH_SUBSTRING(
        manager->GetState(MakeKey(2ul, "k2")),
        "has no preloaded state for key");
}

TEST_F(TSimpleExternalStateManagerTest, SecondPreloadLoadsOnlyNewKeys)
{
    auto manager = MakeManager();
    ExpectLookups(2);

    Preload(manager, {MakeKey(1ul, "k1")});
    Preload(manager, {MakeKey(1ul, "k1"), MakeKey(2ul, "k2")});

    ASSERT_EQ(std::ssize(LookedUp_), 2);
    EXPECT_EQ(LookedUp_[0], std::vector<std::string>{"k1"});
    EXPECT_EQ(LookedUp_[1], std::vector<std::string>{"k2"});
    EXPECT_EQ(GetPayload(manager, MakeKey(1ul, "k1")), "p:k1");
    EXPECT_EQ(GetPayload(manager, MakeKey(2ul, "k2")), "p:k2");
}

TEST_F(TSimpleExternalStateManagerTest, SecondPreloadKeepsMutatedState)
{
    auto manager = MakeManager();
    ExpectLookups(1);

    auto key = MakeKey(1ul, "k1");
    Preload(manager, {key});
    SetPayload(manager, key, "mutated");

    // Already loaded in this epoch: no lookup, no rollback.
    Preload(manager, {key});

    EXPECT_EQ(GetPayload(manager, key), "mutated");

    manager->Sync(New<TFakeRetryableTransaction>());
    Preload(manager, {key});
    auto& state = GetTypedState(manager, key)->Get();
    EXPECT_EQ(state.GetColumnValue<std::string>("payload"), "mutated");
    EXPECT_EQ(state.GetColumnValue<ui64>("updated_at"), 2345u);

    state.SetColumn("updated_at", MakeUnversionedNullValue());
    EXPECT_FALSE(state.IsEmpty());
    state.SetColumnValue("payload", std::nullopt);
    EXPECT_TRUE(state.IsEmpty());
    ExpectSingleDelete(manager, 1, "k1");
}

TEST_F(TSimpleExternalStateManagerTest, PayloadAccessWithPendingColumns)
{
    auto manager = MakeManager();
    ExpectLookups(1);
    auto key = MakeKey(1ul, "k1");
    Preload(manager, {key});
    auto& state = GetTypedState(manager, key)->Get();

    state.SetColumnValue("updated_at", std::nullopt);
    EXPECT_THROW_WITH_SUBSTRING(state.GetPayload(), "ConstructPayload");
    const auto& row = state.ConstructPayload();
    EXPECT_EQ(GetColumn(row, state.GetSchema(), "updated_at").Type, EValueType::Null);
    EXPECT_EQ(&state.GetPayload(), &row);

    state.SetColumnValue("updated_at", ui64{42});
    TPayloadBuilder builder(state.GetSchema());
    builder.Set(std::string("new"), "payload");
    state.SetPayload(builder.Finish());

    EXPECT_EQ(GetColumnValue<std::string>(state.GetPayload(), state.GetSchema(), "payload"), "new");
    EXPECT_EQ(state.GetColumn("updated_at").Type, EValueType::Null);
}

TEST_F(TSimpleExternalStateManagerTest, EraseWithoutPreloadStagesDeleteRow)
{
    auto manager = MakeManager();
    ExpectNoLookups();

    // No schema is known in an erase-only epoch; deletes carry key columns only.
    manager->EraseKeyState(MakeKey(7ul, "expired"));

    ExpectSingleDelete(manager, 7, "expired");
}

TEST_F(TSimpleExternalStateManagerTest, EraseLoadedStateMakesKeyUnreadable)
{
    auto manager = MakeManager();
    ExpectLookups(1);

    auto key = MakeKey(1ul, "k1");
    Preload(manager, {key});
    SetPayload(manager, key, "mutated");
    manager->EraseKeyState(key);

    // Terminal: unreadable, and a repeated preload neither looks the key up nor brings it back.
    EXPECT_THROW_WITH_SUBSTRING(manager->GetState(key), "was erased in this epoch");
    Preload(manager, {key});
    EXPECT_THROW_WITH_SUBSTRING(manager->GetState(key), "was erased in this epoch");
    ExpectSingleDelete(manager, 1, "k1");
}

TEST_F(TSimpleExternalStateManagerTest, PreloadAfterEraseSkipsLookup)
{
    auto manager = MakeManager();
    ExpectNoLookups();

    auto key = MakeKey(1ul, "k1");
    manager->EraseKeyState(key);
    Preload(manager, {key});

    // An erased key is gone for the rest of the epoch.
    EXPECT_THROW_WITH_SUBSTRING(manager->GetState(key), "was erased in this epoch");
}

TEST_F(TSimpleExternalStateManagerTest, EraseEvictsCachedState)
{
    auto manager = MakeManager();
    ExpectLookups(2);

    auto key = MakeKey(1ul, "k1");
    Preload(manager, {key});
    manager->Sync(New<TFakeRetryableTransaction>()); // Caches k1.

    manager->EraseKeyState(key);
    ExpectSingleDelete(manager, 1, "k1");

    // The cached row must not resurrect the deleted state: the next epoch looks it up.
    Preload(manager, {key});
    ASSERT_EQ(std::ssize(LookedUp_), 2);
    EXPECT_EQ(LookedUp_[1], std::vector<std::string>{"k1"});
}

TEST_F(TSimpleExternalStateManagerTest, SyncWithUnchangedStateDoesNotStageRows)
{
    auto manager = MakeManager();
    ExpectLookups(1);
    Preload(manager, {MakeKey(1ul, "k1")});

    auto transaction = New<TFakeRetryableTransaction>();
    manager->Sync(transaction);
    EXPECT_TRUE(transaction->Staged.empty());
}

TEST_F(TSimpleExternalStateManagerTest, SyncWithoutPreloadIsNoOp)
{
    auto manager = MakeManager();

    // A null transaction proves no write path is entered.
    EXPECT_NO_THROW(manager->Sync(/*transaction*/ nullptr));
}

////////////////////////////////////////////////////////////////////////////////

TPipelineSpecPtr MakeTwoStateManagersSpec(
    TStringBuf firstPath,
    TStringBuf secondPath,
    TStringBuf hashExpression = "farm_hash(key)")
{
    return ConvertTo<TPipelineSpecPtr>(NYson::TYsonStringBuf(Format(R""""({
        computations = {
            c = {
                computation_class_name = "NYT::NFlow::TPassthroughComputation";
                group_by_schema = [
                    { name = hash; expression = %Qv; type = uint64;
                        required = %%true; sort_order = ascending; };
                    { name = key; type = string; sort_order = ascending; };
                ];
                key_visitor_streams = { visit = {}; };
                output_stream_ids = [t];
                external_state_managers = {
                    "/first" = {
                        external_state_manager_class_name = "NYT::NFlow::TSimpleExternalStateManager";
                        parameters = { path = %Qv; };
                    };
                    "/second" = {
                        external_state_manager_class_name = "NYT::NFlow::TSimpleExternalStateManager";
                        parameters = { path = %Qv; };
                    };
                };
            };
        };
        streams = {
            t = { schema = [ { name = key; type = string; } ]; };
        };
    })"""",
        hashExpression,
        firstPath,
        secondPath)));
}

TEST(TSimpleExternalStateManagerSpecTest, ExplicitAndImplicitPipelineClusterPathsConflict)
{
    EXPECT_THROW_WITH_SUBSTRING(
        ValidatePipelineSpec(MakeTwoStateManagersSpec("<cluster=c>//tmp/state", "//tmp/state"), TSpecValidationContext("c")),
        "claimed for writing");
}

TEST(TSimpleExternalStateManagerSpecTest, RejectsMessageMetaInGroupingKey)
{
    auto spec = MakeTwoStateManagersSpec(
        "//tmp/first_state",
        "//tmp/second_state",
        "farm_hash([$message_id])");

    const auto& computation = GetOrCrash(spec->Computations, TComputationId("c"));
    auto& managers = computation->ExternalStateManagers;

    for (const auto& [_, manager] : managers) {
        manager->AutoPreload = false;
    }

    EXPECT_THROW_WITH_SUBSTRING(
        ValidatePipelineSpec(spec, {}),
        "does not support virtual message metadata");

    managers.clear();
    EXPECT_NO_THROW(ValidatePipelineSpec(spec, {}));
}

TEST(TSimpleExternalStateManagerSpecTest, AcceptsPayloadOnlyGroupingKey)
{
    auto spec = MakeTwoStateManagersSpec("//tmp/first_state", "//tmp/second_state");
    EXPECT_NO_THROW(ValidatePipelineSpec(spec, {}));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
