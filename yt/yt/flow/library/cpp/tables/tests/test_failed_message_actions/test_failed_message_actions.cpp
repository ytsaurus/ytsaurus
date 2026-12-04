#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>
#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>
#include <yt/yt/flow/library/cpp/misc/status_profiler.h>

#include <yt/yt/flow/library/cpp/pipeline_tables/public.h>

#include <yt/yt/flow/library/cpp/tables/context.h>
#include <yt/yt/flow/library/cpp/tables/failed_message_actions.h>
#include <yt/yt/flow/library/cpp/tables/failed_messages.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/cache/rpc.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/library/query/base/ast.h>
#include <yt/yt/library/query/engine_api/column_evaluator.h>
#include <yt/yt/library/query/engine_api/config.h>

#include <util/generic/map.h>

namespace NYT::NFlow::NTables {

using namespace NApi;
using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

class TFailedMessageActionsTest
    : public testing::Test
{
protected:
    const NYPath::TYPath Path_ = "//failed_message_actions]";
    const NLogging::TLogger Logger = NLogging::TLogger("Test");

    IClientPtr Client_;
    TStreamSpecsPtr Specs_;
    TComputationStreamSpecStoragePtr Storage_;
    NQueryClient::IColumnEvaluatorCachePtr Evaluator_;
    TFailedMessageActionArg Argument_;

    virtual std::vector<TColumnSchema> GetPayloadColumns() const
    {
        return {
            TColumnSchema("key", EValueType::Uint64),
            TColumnSchema("value", EValueType::String),
        };
    }

    void SetUp() override
    {
        Client_ = NClient::NCache::CreateClient();
        WaitFor(Client_->CreateNode(Path_, NObjectClient::EObjectType::MapNode))
            .ThrowOnError();
        for (const auto& name : {"failed_messages", "repaired_messages"}) {
            TCreateNodeOptions options;
            options.Attributes = BuildPipelineTableAttributes(GetOrCrash(GetPipelineTableDefinitions().Tables, name));
            WaitFor(Client_->CreateNode(Path_ + "/" + name, NObjectClient::EObjectType::Table, options))
                .ThrowOnError();
            WaitFor(Client_->MountTable(Path_ + "/" + name))
                .ThrowOnError();
            WaitForPredicate([&] {
                auto state = WaitFor(Client_->GetNode(Path_ + "/" + name + "/@tablet_state"))
                    .ValueOrThrow();
                return ConvertTo<std::string>(state) == "mounted";
            },
                /*iterationCount*/ 100,
                /*period*/ TDuration::MilliSeconds(100));
        }
        auto spec = New<TStreamSpec>();
        auto columns = GetPayloadColumns();
        spec->Schema = New<TTableSchema>(columns);
        auto currentSpec = New<TStreamSpec>();
        columns.emplace_back("added", EValueType::String);
        currentSpec->Schema = New<TTableSchema>(std::move(columns));
        // Repairs use the captured schema even after a stream schema update.
        Specs_ = New<TStreamSpecs>(THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>>{
            {TStreamId("input"), {{TStreamSpecId(1), spec}, {TStreamSpecId(2), currentSpec}}},
        });
        Evaluator_ = NQueryClient::CreateColumnEvaluatorCache(New<NQueryClient::TColumnEvaluatorCacheConfig>());
        Storage_ = New<TComputationStreamSpecStorage>(
            Specs_,
            New<TTableSchema>(std::vector{TColumnSchema("key", EValueType::Uint64)}),
            CreatePayloadConverterCache(Evaluator_));
        Argument_.ComputationId = TComputationId("capture");
        Argument_.StreamId = TStreamId("input");
        Argument_.Key = MakeKey(ui64(7));
        Argument_.MessageId = TMessageId(std::string("id\0\xff", 4));
        Argument_.Payload = TYsonString(TStringBuf("{key=7u;value=\"fixed\";}"));

        auto context = New<TContext>();
        context->PipelinePath = Path_;
        context->LoadThroughputThrottler = New<TLoadThroughputThrottler>("Test", Logger, NProfiling::TProfiler());
        auto table = New<TFailedMessages>(
            context,
            Specs_,
            "worker",
            TFlowCoreTarget("test"),
            GetUnlimitedThrottler(),
            CreateSyncStatusProfiler()->ErrorState("/write_quota"));
        TMessageBuilder builder(*Argument_.StreamId, spec->Schema);
        builder.SetMessageId(Argument_.MessageId);
        builder.SetEventTimestamp(TSystemTimestamp(12));
        builder.SetSystemTimestamp(TSystemTimestamp(13));
        builder.SetAlignmentTimestamp(TSystemTimestamp(13));
        builder.Payload().Set(ui64(7), 0);
        builder.Payload().Set(std::string("broken"), 1);
        auto batch = CreateRetryableTransaction();
        table->Write(batch, Argument_.ComputationId, TPartitionId(TGuid::Create()), TSystemTimestamp(13), {{New<TInputMessage>(builder.Finish(), *Argument_.Key), TError("broken")}});
        auto transaction = Begin();
        batch->DoAttempt(transaction);
        WaitFor(transaction->Commit())
            .ThrowOnError();
    }

    void TearDown() override
    {
        TRemoveNodeOptions options;
        options.Recursive = true;
        WaitFor(Client_->RemoveNode(Path_, options))
            .ThrowOnError();
    }

    ITransactionPtr Begin()
    {
        return WaitFor(Client_->StartTransaction(NTransactionClient::ETransactionType::Tablet))
            .ValueOrThrow();
    }

    std::string Apply(const ITransactionPtr& transaction, bool repair = true)
    {
        return ApplyFailedMessageAction(transaction, Path_, ResolveFailedMessageActionArg(transaction, Path_, Argument_), repair, Storage_, Evaluator_, Logger);
    }

    IUnversionedRowsetPtr Read(const std::string& table)
    {
        return WaitFor(Client_->SelectRows(Format("* from %v", NQueryClient::NAst::FormatId(Path_ + "/" + table))))
            .ValueOrThrow()
            .Rowset;
    }

    void CloneFailure(const TStreamId& streamId, const TKey& key, std::optional<TMessageId> messageId = std::nullopt)
    {
        auto source = Read("failed_messages");
        auto names = source->GetNameTable();
        auto streamField = names->GetIdOrRegisterName("stream_id");
        auto keyField = names->GetIdOrRegisterName("key");
        auto messageIdField = names->GetIdOrRegisterName("message_id");
        auto keyYson = ConvertToYsonString(key.Underlying());
        TUnversionedRowBuilder builder;
        for (const auto& value : source->GetRows()[0]) {
            if (value.Id == streamField) {
                builder.AddValue(MakeUnversionedStringValue(streamId.Underlying(), streamField));
            } else if (value.Id == keyField) {
                builder.AddValue(MakeUnversionedAnyValue(keyYson.AsStringBuf(), keyField));
            } else if (value.Id == messageIdField && messageId) {
                builder.AddValue(MakeUnversionedStringValue(messageId->Underlying(), messageIdField));
            } else {
                builder.AddValue(value);
            }
        }
        auto buffer = New<TRowBuffer>();
        auto transaction = Begin();
        transaction->WriteRows(Path_ + "/failed_messages", names, MakeSharedRange(std::vector<TUnversionedRow>{buffer->CaptureRow(builder.GetRow())}, buffer));
        WaitFor(transaction->Commit())
            .ThrowOnError();
    }

    TYsonString Snapshot(const std::string& table)
    {
        auto rows = Read(table);
        return ConvertToYsonString(std::vector<TUnversionedRow>(rows->GetRows().begin(), rows->GetRows().end()));
    }
};

TEST_W(TFailedMessageActionsTest, AbortAndConcurrentActionsAreAtomic)
{
    Argument_.StreamId.reset();
    Argument_.Key.reset();
    auto before = Snapshot("failed_messages");
    auto aborted = Begin();
    EXPECT_EQ(Apply(aborted), "Queued");
    WaitFor(aborted->Abort())
        .ThrowOnError();
    EXPECT_EQ(Snapshot("failed_messages"), before);
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());

    auto repair = Begin();
    auto discard = Begin();
    EXPECT_EQ(Apply(repair), "Queued");
    Argument_.Payload.reset();
    EXPECT_EQ(Apply(discard, /*repair*/ false), "Discarded");
    WaitFor(repair->Commit())
        .ThrowOnError();
    EXPECT_FALSE(WaitFor(discard->Commit()).IsOK());
    auto retry = Begin();
    EXPECT_THROW(Apply(retry, /*repair*/ false), TErrorException);
    EXPECT_EQ(Read("repaired_messages")->GetRows().Size(), 1u);
}

TEST_W(TFailedMessageActionsTest, ConflictingRepairDoesNotLeaveAnOrphan)
{
    auto repair = Begin();
    auto discard = Begin();
    Apply(repair);
    Argument_.Payload.reset();
    Apply(discard, /*repair*/ false);
    WaitFor(discard->Commit())
        .ThrowOnError();
    EXPECT_FALSE(WaitFor(repair->Commit()).IsOK());
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
    Argument_.Payload = TYsonString(TStringBuf("{key=7u;value=\"fixed\";}"));
    EXPECT_THROW(Apply(Begin()), TErrorException);
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
}

TEST_W(TFailedMessageActionsTest, IdenticalRepairPreservesAuditAndRejectsChanges)
{
    Argument_.EventTimestamp = 99;
    auto transaction = Begin();
    Apply(transaction);
    WaitFor(transaction->Commit())
        .ThrowOnError();
    auto audit = Snapshot("failed_messages");
    auto request = Snapshot("repaired_messages");
    transaction = Begin();
    EXPECT_EQ(Apply(transaction), "Queued");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    EXPECT_EQ(Snapshot("failed_messages"), audit);
    EXPECT_EQ(Snapshot("repaired_messages"), request);
    Argument_.EventTimestamp = 100;
    EXPECT_THROW(Apply(Begin()), TErrorException);
    Argument_.EventTimestamp = 99;
    Argument_.Payload = TYsonString(TStringBuf("{key=7u;value=\"different\";}"));
    EXPECT_THROW(Apply(Begin()), TErrorException);
    EXPECT_EQ(Snapshot("failed_messages"), audit);
    EXPECT_EQ(Snapshot("repaired_messages"), request);
}

TEST_W(TFailedMessageActionsTest, InvalidPayloadAndKeyDoNotChangeEitherTable)
{
    auto before = Snapshot("failed_messages");
    for (auto payload : {"{key=8u;value=\"fixed\";}", "{key=7u;value=42;}", "{key=7u;value=\"fixed\";unknown=1;}", "[7u;]", "[7u;\"fixed\";1;]"}) {
        Argument_.Payload = TYsonString(TStringBuf(payload));
        auto transaction = Begin();
        EXPECT_THROW(Apply(transaction), TErrorException);
        WaitFor(transaction->Abort())
            .ThrowOnError();
    }
    Argument_.Payload = TYsonString(TStringBuf("{key=7u;value=\"fixed\";}"));
    Argument_.EventTimestamp = 0;
    EXPECT_THROW(Apply(Begin()), TErrorException);
    Argument_.EventTimestamp = MaxAdequateTimestamp.Underlying() + 1;
    EXPECT_THROW(Apply(Begin()), TErrorException);
    Argument_.EventTimestamp.reset();
    Argument_.MessageId = TMessageId("missing");
    EXPECT_THROW(Apply(Begin()), TErrorException);
    EXPECT_EQ(Snapshot("failed_messages"), before);
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
}

TEST_W(TFailedMessageActionsTest, MissingNullableColumnRequiresExplicitNull)
{
    auto before = Snapshot("failed_messages");
    Argument_.Payload = TYsonString(TStringBuf("{key=7u;}"));
    auto transaction = Begin();
    EXPECT_THROW_THAT(Apply(transaction), testing::HasSubstr("Missing column \"value\" in payload"));
    WaitFor(transaction->Abort())
        .ThrowOnError();
    EXPECT_EQ(Snapshot("failed_messages"), before);
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());

    Argument_.Payload = TYsonString(TStringBuf("{key=7u;value=#;}"));
    transaction = Begin();
    EXPECT_EQ(Apply(transaction), "Queued");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    auto queued = Snapshot("repaired_messages");
    auto audit = Snapshot("failed_messages");
    Argument_.Payload = TYsonString(TStringBuf("[7u;#;]"));
    transaction = Begin();
    EXPECT_EQ(Apply(transaction), "Queued");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    EXPECT_EQ(Snapshot("repaired_messages"), queued);
    EXPECT_EQ(Snapshot("failed_messages"), audit);
}

class TFailedMessageActionsComplexPayloadTest
    : public TFailedMessageActionsTest
{
protected:
    std::vector<TColumnSchema> GetPayloadColumns() const override
    {
        return {
            TColumnSchema("key", EValueType::Uint64),
            TColumnSchema("value", EValueType::String),
            TColumnSchema("tags", OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String)))),
            TColumnSchema("metadata", EValueType::Any),
        };
    }
};

TEST_W(TFailedMessageActionsComplexPayloadTest, PositionalPayloadMatchesNamedPayload)
{
    Argument_.Payload = TYsonString(TStringBuf("{key=7u;value=\"fixed\";tags=[\"x\";];metadata={z=1;a=2;};}"));
    auto transaction = Begin();
    EXPECT_EQ(Apply(transaction), "Queued");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    auto queued = Snapshot("repaired_messages");
    auto audit = Snapshot("failed_messages");

    Argument_.Payload = TYsonString(TStringBuf("[7u;\"fixed\";[\"x\";];{a=2;z=1;};]"));
    transaction = Begin();
    EXPECT_EQ(Apply(transaction), "Queued");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    EXPECT_EQ(Snapshot("repaired_messages"), queued);
    EXPECT_EQ(Snapshot("failed_messages"), audit);
}

TEST_W(TFailedMessageActionsTest, ShortSelectorRepairsTheStoredKey)
{
    Argument_.StreamId.reset();
    Argument_.Key.reset();
    auto transaction = Begin();
    EXPECT_EQ(Apply(transaction), "Queued");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    auto rows = Read("repaired_messages");
    ASSERT_EQ(rows->GetRows().Size(), 1u);
    auto keyField = rows->GetNameTable()->GetIdOrRegisterName("key");
    EXPECT_EQ(ConvertTo<TKey>(FromUnversionedValue<TYsonString>(rows->GetRows()[0][keyField])), MakeKey(ui64(7)));
}

TEST_W(TFailedMessageActionsTest, ShortSelectorMatchesExactMessageId)
{
    CloneFailure(TStreamId("input"), MakeKey(ui64(5)), TMessageId("before-1"));
    CloneFailure(TStreamId("input"), MakeKey(ui64(6)), TMessageId("before-2"));
    CloneFailure(TStreamId("input"), MakeKey(ui64(7)), TMessageId("later"));
    CloneFailure(TStreamId("input"), MakeKey(ui64(7)), TMessageId(std::string(Argument_.MessageId.Underlying()) + "suffix"));

    Argument_.StreamId.reset();
    Argument_.Key.reset();
    auto repair = Begin();
    EXPECT_EQ(Apply(repair), "Queued");
    WaitFor(repair->Commit())
        .ThrowOnError();

    CloneFailure(TStreamId("input"), MakeKey(ui64(8)), Argument_.MessageId);
    auto ambiguous = Begin();
    EXPECT_THROW_THAT(Apply(ambiguous), testing::HasSubstr("Several failed messages match"));
    WaitFor(ambiguous->Abort())
        .ThrowOnError();

    Argument_.Payload.reset();
    Argument_.MessageId = TMessageId("before-2");
    auto discard = Begin();
    EXPECT_EQ(Apply(discard, /*repair*/ false), "Discarded");
    WaitFor(discard->Commit())
        .ThrowOnError();
}

TEST_W(TFailedMessageActionsTest, ShortSelectorRejectsMissingMessageAndWrongFilters)
{
    auto before = Snapshot("failed_messages");
    Argument_.Payload.reset();
    Argument_.Key.reset();
    Argument_.StreamId = TStreamId("missing");
    EXPECT_THROW_THAT(Apply(Begin(), /*repair*/ false), testing::HasSubstr("Failed message does not exist"));
    Argument_.StreamId.reset();
    Argument_.MessageId = TMessageId("missing");
    EXPECT_THROW_THAT(Apply(Begin(), /*repair*/ false), testing::HasSubstr("Failed message does not exist"));
    EXPECT_EQ(Snapshot("failed_messages"), before);
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
}

TEST_W(TFailedMessageActionsTest, DuplicateIdsRequireAKeyFilter)
{
    CloneFailure(TStreamId("input"), MakeKey(ui64(8)));
    auto before = Snapshot("failed_messages");
    Argument_.StreamId.reset();
    Argument_.Key.reset();
    EXPECT_THROW_THAT(Apply(Begin()), testing::HasSubstr("Several failed messages match"));
    Argument_.Payload.reset();
    EXPECT_THROW_THAT(Apply(Begin(), /*repair*/ false), testing::HasSubstr("Several failed messages match"));
    Argument_.StreamId = TStreamId("input");
    EXPECT_THROW_THAT(Apply(Begin(), /*repair*/ false), testing::HasSubstr("specify key"));
    EXPECT_EQ(Snapshot("failed_messages"), before);
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
    Argument_.StreamId.reset();
    Argument_.Key = MakeKey(ui64(8));
    auto transaction = Begin();
    EXPECT_EQ(Apply(transaction, /*repair*/ false), "Discarded");
    WaitFor(transaction->Commit())
        .ThrowOnError();
}

TEST_W(TFailedMessageActionsTest, DuplicateIdsRequireAStreamFilter)
{
    CloneFailure(TStreamId("removed_stream"), MakeKey(ui64(7)));
    auto before = Snapshot("failed_messages");
    Argument_.Payload.reset();
    Argument_.StreamId.reset();
    EXPECT_THROW_THAT(Apply(Begin(), /*repair*/ false), testing::HasSubstr("specify stream_id"));
    EXPECT_EQ(Snapshot("failed_messages"), before);
    Argument_.Key.reset();
    Argument_.StreamId = TStreamId("removed_stream");
    auto transaction = Begin();
    EXPECT_EQ(Apply(transaction, /*repair*/ false), "Discarded");
    WaitFor(transaction->Commit())
        .ThrowOnError();
}

TEST_W(TFailedMessageActionsTest, KeyFilterPreservesBinaryValues)
{
    auto binaryKey = MakeKey(std::string("key\0\xff", 5));
    CloneFailure(TStreamId("input"), binaryKey);
    Argument_.Payload.reset();
    Argument_.StreamId.reset();
    Argument_.Key = binaryKey;
    auto transaction = Begin();
    EXPECT_EQ(Apply(transaction, /*repair*/ false), "Discarded");
    WaitFor(transaction->Commit())
        .ThrowOnError();
}

TEST_W(TFailedMessageActionsTest, SelectorUsesTheTransactionSnapshot)
{
    Argument_.Payload.reset();
    Argument_.StreamId.reset();
    Argument_.Key.reset();
    auto transaction = Begin();
    CloneFailure(TStreamId("input"), MakeKey(ui64(8)));
    EXPECT_EQ(Apply(transaction, /*repair*/ false), "Discarded");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    EXPECT_THROW_THAT(Apply(Begin(), /*repair*/ false), testing::HasSubstr("Several failed messages match"));
}

TEST_W(TFailedMessageActionsTest, DiscardIsIdempotentAndPreventsRepair)
{
    Argument_.Payload.reset();
    auto transaction = Begin();
    EXPECT_EQ(Apply(transaction, /*repair*/ false), "Discarded");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    auto audit = Snapshot("failed_messages");
    transaction = Begin();
    EXPECT_EQ(Apply(transaction, /*repair*/ false), "Discarded");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    EXPECT_EQ(Snapshot("failed_messages"), audit);
    Argument_.Payload = TYsonString(TStringBuf("{key=7u;value=\"fixed\";}"));
    EXPECT_THROW(Apply(Begin()), TErrorException);
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
