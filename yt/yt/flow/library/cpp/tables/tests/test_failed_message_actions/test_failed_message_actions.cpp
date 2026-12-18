#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>
#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/flow/library/cpp/pipeline_tables/public.h>

#include <yt/yt/flow/library/cpp/tables/context.h>
#include <yt/yt/flow/library/cpp/tables/failed_message_actions.h>
#include <yt/yt/flow/library/cpp/tables/failed_messages.h>
#include <yt/yt/flow/library/cpp/tables/repaired_messages.h>

#include <yt/yt/flow/library/cpp/tables/tests/lib/helpers.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/cache/rpc.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/library/query/base/ast.h>
#include <yt/yt/library/query/engine_api/column_evaluator.h>
#include <yt/yt/library/query/engine_api/config.h>

#include <util/generic/map.h>
#include <util/generic/size_literals.h>

namespace NYT::NFlow::NTables {

using namespace NApi;
using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

std::string SerializePayload(std::vector<TUnversionedValue> values)
{
    for (int index = 0; index < std::ssize(values); ++index) {
        values[index].Id = index;
    }
    return SerializeToString(TRange(values));
}

std::string MakeRepairPayload(ui64 key, TStringBuf value)
{
    return SerializePayload({MakeUnversionedUint64Value(key), MakeUnversionedStringValue(value)});
}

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
    TFailedMessagesStorePtr FailureWriter_;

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
            NTables::NTesting::CreatePipelineTable(Client_, Path_, name, GetOrCrash(GetPipelineTableDefinitions().Tables, name));
            NTables::NTesting::WaitUntilTableMounted(Client_, Path_ + "/" + name);
        }
        auto spec = New<TStreamSpec>();
        auto columns = GetPayloadColumns();
        spec->Schema = New<TTableSchema>(columns);
        auto secondStreamSpec = New<TStreamSpec>();
        secondStreamSpec->Schema = New<TTableSchema>(columns);
        auto currentSpec = New<TStreamSpec>();
        columns.emplace_back("added", EValueType::String);
        currentSpec->Schema = New<TTableSchema>(std::move(columns));
        // Repairs use the captured schema even after a stream schema update.
        Specs_ = New<TStreamSpecs>(THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>>{
            {TStreamId("input"), {{TStreamSpecId(1), spec}, {TStreamSpecId(2), currentSpec}}},
            {TStreamId("second_input"), {{TStreamSpecId(3), secondStreamSpec}}},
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
        Argument_.Payload = MakeRepairPayload(7, "fixed");

        auto context = New<TContext>();
        context->PipelinePath = Path_;
        context->LoadThroughputThrottler = New<TLoadThroughputThrottler>("Test", Logger, NProfiling::TProfiler());
        FailureWriter_ = New<TFailedMessagesStore>(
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
        FailureWriter_->Register(Argument_.ComputationId, TPartitionId(TGuid::Create()), TSystemTimestamp(13), {{New<TInputMessage>(builder.Finish(), *Argument_.Key), TError("broken")}});
        FailureWriter_->Sync(batch);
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
        return ApplyFailedMessageAction(transaction, Path_, ResolveFailedMessageActionArg(transaction, Path_, Argument_), repair, Storage_);
    }

    IUnversionedRowsetPtr Read(const std::string& table)
    {
        return WaitFor(Client_->SelectRows(Format("* from %v", NQueryClient::NAst::FormatId(Path_ + "/" + table))))
            .ValueOrThrow()
            .Rowset;
    }

    void CloneFailure(const TStreamId& streamId, const TKey& key, std::optional<TMessageId> messageId = std::nullopt, bool resetAction = false)
    {
        auto source = Read("failed_messages");
        auto names = source->GetNameTable();
        auto streamField = names->GetIdOrRegisterName("stream_id");
        auto keyField = names->GetIdOrRegisterName("key");
        auto messageIdField = names->GetIdOrRegisterName("message_id");
        auto specIdField = names->GetIdOrRegisterName("stream_spec_id");
        auto originalStreamId = FromUnversionedValue<TStreamId>(source->GetRows()[0][source->GetSchema()->GetColumnIndexOrThrow("stream_id")]);
        auto keyYson = ConvertToYsonString(key.Underlying());
        TUnversionedRowBuilder builder;
        for (const auto& value : source->GetRows()[0]) {
            const auto& name = names->GetName(value.Id);
            if (resetAction && (name == "replay_status" || name == "replay_action" || name == "repair_payload" || name == "action_timestamp")) {
                continue;
            }
            if (value.Id == streamField) {
                builder.AddValue(MakeUnversionedStringValue(streamId.Underlying(), streamField));
            } else if (value.Id == keyField) {
                builder.AddValue(MakeUnversionedAnyValue(keyYson.AsStringBuf(), keyField));
            } else if (value.Id == messageIdField && messageId) {
                builder.AddValue(MakeUnversionedStringValue(messageId->Underlying(), messageIdField));
            } else if (value.Id == specIdField && streamId != originalStreamId && Specs_->HasStream(streamId)) {
                builder.AddValue(MakeUnversionedInt64Value(Specs_->GetLastSpecId(streamId).Underlying(), specIdField));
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

    TRepairedMessagesStorePtr CreateRepairedMessagesStore(
        TPartitionPtr partition = nullptr,
        THashSet<TStreamId> inputStreamIds = {TStreamId("input")})
    {
        if (!partition) {
            partition = New<TPartition>();
            partition->SourceKey = Argument_.Key;
        }
        partition->ComputationId = Argument_.ComputationId;
        auto context = New<TContext>();
        context->Client = Client_;
        context->PipelinePath = Path_;
        context->LoadThroughputThrottler = New<TLoadThroughputThrottler>("Test", Logger, NProfiling::TProfiler());
        return New<TRepairedMessagesStore>(context, partition, Storage_, std::move(inputStreamIds));
    }

    void QueueRepair()
    {
        auto transaction = Begin();
        EXPECT_EQ(Apply(transaction), "Queued");
        WaitFor(transaction->Commit())
            .ThrowOnError();
    }

    void CompleteRepairs(const TRepairedMessagesStorePtr& store, const std::vector<TInputMessageConstPtr>& messages)
    {
        auto batch = CreateRetryableTransaction();
        store->Confirm(batch, messages, TInstant::Seconds(100));
        auto transaction = Begin();
        batch->DoAttempt(transaction);
        WaitFor(transaction->Commit())
            .ThrowOnError();
    }

    void PatchRow(const std::string& table, const char* name, TUnversionedValue value)
    {
        auto rows = Read(table);
        auto names = rows->GetNameTable();
        value.Id = names->GetIdOrThrow(name);
        TUnversionedRowBuilder builder;
        for (const auto& original : rows->GetRows()[0]) {
            builder.AddValue(original.Id == value.Id ? value : original);
        }
        auto buffer = New<TRowBuffer>();
        auto transaction = Begin();
        transaction->WriteRows(Path_ + "/" + table, names, MakeSharedRange(std::vector<TUnversionedRow>{buffer->CaptureRow(builder.GetRow())}, buffer));
        WaitFor(transaction->Commit())
            .ThrowOnError();
    }
};

TEST_W(TFailedMessageActionsTest, RepairReaderUsesCapturedSchemaAndEventTimestamp)
{
    Argument_.EventTimestamp = 99;
    QueueRepair();
    const auto readStartedAt = TSystemTimestamp(TInstant::Now().Seconds());
    auto messages = WaitFor(CreateRepairedMessagesStore()->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages[0]->StreamId, *Argument_.StreamId);
    EXPECT_EQ(messages[0]->MessageId, Argument_.MessageId);
    EXPECT_EQ(messages[0]->Key, *Argument_.Key);
    EXPECT_EQ(messages[0]->PayloadSchema, Storage_->GetSchema(TStreamSpecId(1)));
    EXPECT_EQ(GetColumnValue<std::string>(*messages[0], "value"), "fixed");
    EXPECT_EQ(messages[0]->EventTimestamp, TSystemTimestamp(99));
    EXPECT_GE(messages[0]->SystemTimestamp, readStartedAt);
    EXPECT_LE(messages[0]->SystemTimestamp, TSystemTimestamp(TInstant::Now().Seconds()));
    EXPECT_EQ(messages[0]->AlignmentTimestamp, messages[0]->SystemTimestamp);
}

TEST_W(TFailedMessageActionsTest, RepairReaderSeesNewCommitAfterEmptyReadAndRestart)
{
    auto reader = CreateRepairedMessagesStore();
    EXPECT_TRUE(WaitFor(reader->Read(*Argument_.StreamId, 1, 10_MB))
            .ValueOrThrow()
            .empty());

    auto transaction = Begin();
    EXPECT_EQ(Apply(transaction), "Queued");
    EXPECT_TRUE(WaitFor(reader->Read(*Argument_.StreamId, 1, 10_MB))
            .ValueOrThrow()
            .empty());
    WaitFor(transaction->Commit())
        .ThrowOnError();

    auto batch = WaitFor(reader->Read(*Argument_.StreamId, 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(batch.size(), 1u);
    EXPECT_EQ(batch.front()->MessageId, Argument_.MessageId);

    reader = CreateRepairedMessagesStore();
    batch = WaitFor(reader->Read(*Argument_.StreamId, 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(batch.size(), 1u);
    EXPECT_EQ(batch.front()->MessageId, Argument_.MessageId);
}

TEST_W(TFailedMessageActionsTest, RepairReaderChecksHalfOpenRangeAndRestartsAtItsBeginning)
{
    QueueRepair();
    auto partition = New<TPartition>();
    partition->LowerKey = MakeKey(ui64(7));
    partition->UpperKey = MakeKey(ui64(8));
    auto reader = CreateRepairedMessagesStore(partition);
    ASSERT_EQ(WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
            .ValueOrThrow()
            .size(),
        1u);
    auto originalId = Argument_.MessageId;
    CloneFailure(TStreamId("input"), MakeKey(ui64(7)), TMessageId("earlier"), /*resetAction*/ true);
    Argument_.MessageId = TMessageId("earlier");
    QueueRepair();
    // A prior read must not hide a repair inserted before its last returned key.
    auto messages = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages[0]->MessageId, Argument_.MessageId);
    CompleteRepairs(reader, messages);
    auto remaining = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(remaining.size(), 1u);
    EXPECT_EQ(remaining[0]->MessageId, originalId);
    auto neighbour = New<TPartition>();
    neighbour->LowerKey = MakeKey(ui64(6));
    neighbour->UpperKey = MakeKey(ui64(7));
    EXPECT_TRUE(WaitFor(CreateRepairedMessagesStore(neighbour)->Read(TStreamId("input"), 1, 10_MB))
            .ValueOrThrow()
            .empty());
    neighbour = New<TPartition>();
    neighbour->LowerKey = MakeKey(ui64(8));
    neighbour->UpperKey = MaxKey();
    EXPECT_TRUE(WaitFor(CreateRepairedMessagesStore(neighbour)->Read(TStreamId("input"), 1, 10_MB))
            .ValueOrThrow()
            .empty());
}

TEST_W(TFailedMessageActionsTest, RepairReaderReadsAcrossKeysAndBinaryIds)
{
    std::vector<std::pair<TKey, TMessageId>> expected;
    for (ui64 key : {5, 6, 7}) {
        for (int suffix = 0; suffix < 3; ++suffix) {
            auto messageId = TMessageId(std::string("id\0", 3) + static_cast<char>(suffix));
            CloneFailure(TStreamId("input"), MakeKey(key), messageId, /*resetAction*/ true);
            Argument_.Key = MakeKey(key);
            Argument_.MessageId = messageId;
            Argument_.Payload = MakeRepairPayload(key, "fixed");
            QueueRepair();
            expected.emplace_back(*Argument_.Key, messageId);
        }
    }
    auto partition = New<TPartition>();
    partition->LowerKey = MakeKey(ui64(5));
    partition->UpperKey = MakeKey(ui64(8));
    auto store = CreateRepairedMessagesStore(partition);
    auto messages = WaitFor(store->Read(TStreamId("input"), 20, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), expected.size());
    for (int index = 0; index < std::ssize(messages); ++index) {
        EXPECT_EQ(messages[index]->Key, expected[index].first);
        EXPECT_EQ(messages[index]->MessageId, expected[index].second);
    }
    CompleteRepairs(store, messages);
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
}

TEST_W(TFailedMessageActionsTest, RepairReaderLeavesByteLimitedSuffixForNextRead)
{
    Argument_.Payload = MakeRepairPayload(7, std::string(4_KB, 'x'));
    for (auto messageId : {"a", "b", "c"}) {
        CloneFailure(*Argument_.StreamId, *Argument_.Key, TMessageId(messageId), /*resetAction*/ true);
        Argument_.MessageId = TMessageId(messageId);
        QueueRepair();
    }
    auto store = CreateRepairedMessagesStore();
    auto first = WaitFor(store->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(first.size(), 1u);
    const auto byteLimit = first.front()->ByteSize + 1;
    for (auto messageId : {"a", "c"}) {
        auto messages = WaitFor(store->Read(TStreamId("input"), 10, byteLimit))
            .ValueOrThrow();
        ASSERT_EQ(messages.size(), messageId == std::string_view("a") ? 2u : 1u);
        EXPECT_EQ(messages.front()->MessageId, TMessageId(messageId));
        CompleteRepairs(store, messages);
    }
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
}

TEST_W(TFailedMessageActionsTest, RepairReaderRequiresOwnershipAndKeepsRepairUntilCommit)
{
    EXPECT_THROW_THAT(CreateRepairedMessagesStore(New<TPartition>()), testing::HasSubstr("requires a partition key range or a source key"));
    auto partition = New<TPartition>();
    partition->LowerKey = MinKey();
    EXPECT_THROW(CreateRepairedMessagesStore(partition), TErrorException);
    const auto originalId = Argument_.MessageId;
    QueueRepair();
    auto reader = CreateRepairedMessagesStore();
    CloneFailure(TStreamId("input"), MakeKey(ui64(7)), TMessageId("another"), /*resetAction*/ true);
    Argument_.MessageId = TMessageId("another");
    QueueRepair();
    auto messages = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages[0]->MessageId, Argument_.MessageId);
    auto repeated = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(repeated.size(), 1u);
    EXPECT_EQ(repeated[0]->MessageId, messages[0]->MessageId);
    CompleteRepairs(reader, messages);
    auto next = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(next.size(), 1u);
    EXPECT_EQ(next[0]->MessageId, originalId);
    partition = New<TPartition>();
    partition->SourceKey = MakeKey(ui64(8));
    EXPECT_TRUE(WaitFor(CreateRepairedMessagesStore(partition)->Read(TStreamId("input"), 1, 10_MB))
            .ValueOrThrow()
            .empty());
}

TEST_W(TFailedMessageActionsTest, RepairReaderSeparatesComputationsWithTheSameMessageIdentity)
{
    const auto originalComputationId = Argument_.ComputationId;
    PatchRow("failed_messages", "computation_id", MakeUnversionedStringValue("another_computation"));
    QueueRepair();
    Argument_.ComputationId = TComputationId("another_computation");
    Argument_.Payload = MakeRepairPayload(7, "another");
    QueueRepair();
    ASSERT_EQ(Read("repaired_messages")->GetRows().Size(), 2u);

    Argument_.ComputationId = originalComputationId;
    auto messages = WaitFor(CreateRepairedMessagesStore()->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages[0]->MessageId, Argument_.MessageId);
    EXPECT_EQ(GetColumnValue<std::string>(*messages[0], "value"), "fixed");

    Argument_.ComputationId = TComputationId("another_computation");
    messages = WaitFor(CreateRepairedMessagesStore()->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages[0]->MessageId, Argument_.MessageId);
    EXPECT_EQ(GetColumnValue<std::string>(*messages[0], "value"), "another");
}

TEST_W(TFailedMessageActionsTest, RepairReaderPreservesSeveralInputStreamsForTheSameKey)
{
    QueueRepair();
    CloneFailure(TStreamId("second_input"), *Argument_.Key, Argument_.MessageId, /*resetAction*/ true);
    Argument_.StreamId = TStreamId("second_input");
    QueueRepair();
    auto store = CreateRepairedMessagesStore(/*partition*/ nullptr, {TStreamId("input"), TStreamId("second_input")});
    auto first = WaitFor(store->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    auto second = WaitFor(store->Read(TStreamId("second_input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(first.size(), 1u);
    ASSERT_EQ(second.size(), 1u);
    EXPECT_EQ(first[0]->MessageId, second[0]->MessageId);
    EXPECT_EQ(first[0]->Key, second[0]->Key);
    EXPECT_EQ(first[0]->StreamId, TStreamId("input"));
    EXPECT_EQ(second[0]->StreamId, TStreamId("second_input"));
    EXPECT_EQ(first[0]->PayloadSchema, Storage_->GetSchema(TStreamSpecId(1)));
    EXPECT_EQ(second[0]->PayloadSchema, Storage_->GetSchema(TStreamSpecId(3)));
}

TEST_W(TFailedMessageActionsTest, RepairReaderFiltersRemovedAndBlockedInputsBeforeLimit)
{
    QueueRepair();
    CloneFailure(TStreamId("second_input"), *Argument_.Key, Argument_.MessageId, /*resetAction*/ true);
    Argument_.StreamId = TStreamId("second_input");
    QueueRepair();
    auto activeReader = CreateRepairedMessagesStore(/*partition*/ nullptr, {TStreamId("second_input")});
    auto messages = WaitFor(activeReader->Read(TStreamId("second_input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages[0]->StreamId, TStreamId("second_input"));

    auto bothReader = CreateRepairedMessagesStore(/*partition*/ nullptr, {TStreamId("input"), TStreamId("second_input")});
    messages = WaitFor(bothReader->Read(TStreamId("second_input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages[0]->StreamId, TStreamId("second_input"));

    auto completion = CreateRetryableTransaction();
    activeReader->Confirm(completion, messages, TInstant::MilliSeconds(123456));
    auto transaction = Begin();
    completion->DoAttempt(transaction);
    WaitFor(transaction->Commit())
        .ThrowOnError();
    auto remaining = Read("repaired_messages");
    ASSERT_EQ(remaining->GetRows().Size(), 1u);
    EXPECT_EQ(FromUnversionedValue<TStreamId>(remaining->GetRows()[0][remaining->GetSchema()->GetColumnIndexOrThrow("stream_id")]), TStreamId("input"));
    EXPECT_TRUE(WaitFor(activeReader->Read(TStreamId("second_input"), 1, 10_MB))
            .ValueOrThrow()
            .empty());
}

TEST_W(TFailedMessageActionsTest, RepairCompletionAbortsAndRetriesAtomically)
{
    QueueRepair();
    auto reader = CreateRepairedMessagesStore();
    auto messages = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    auto before = Snapshot("failed_messages");
    auto pending = Snapshot("repaired_messages");
    auto batch = CreateRetryableTransaction();
    const auto replayAt = TInstant::MilliSeconds(123456);
    reader->Confirm(batch, messages, replayAt);
    auto transaction = Begin();
    batch->DoAttempt(transaction);
    WaitFor(transaction->Abort())
        .ThrowOnError();
    EXPECT_EQ(Snapshot("failed_messages"), before);
    EXPECT_EQ(Snapshot("repaired_messages"), pending);
    // Retrying the epoch's write set does not count the aborted attempt.
    transaction = Begin();
    batch->DoAttempt(transaction);
    WaitFor(transaction->Commit())
        .ThrowOnError();
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
    auto audit = Read("failed_messages");
    EXPECT_EQ(FromUnversionedValue<std::string>(audit->GetRows()[0][audit->GetSchema()->GetColumnIndexOrThrow("replay_status")]), "Repaired");
    EXPECT_EQ(FromUnversionedValue<ui64>(audit->GetRows()[0][audit->GetSchema()->GetColumnIndexOrThrow("replay_attempts")]), 1u);
    EXPECT_EQ(FromUnversionedValue<ui64>(audit->GetRows()[0][audit->GetSchema()->GetColumnIndexOrThrow("replay_at")]), replayAt.MilliSeconds());
    EXPECT_TRUE(WaitFor(CreateRepairedMessagesStore()->Read(TStreamId("input"), 1, 10_MB))
            .ValueOrThrow()
            .empty());
    EXPECT_THROW(batch->DoAttempt(Begin()), TErrorException);
}

TEST_W(TFailedMessageActionsTest, ConcurrentRepairCompletionsCannotBothCommit)
{
    QueueRepair();
    auto reader = CreateRepairedMessagesStore();
    auto messages = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    auto first = CreateRetryableTransaction();
    auto second = CreateRetryableTransaction();
    reader->Confirm(first, messages, TInstant::MilliSeconds(123456));
    reader->Confirm(second, messages, TInstant::MilliSeconds(123457));
    auto firstTransaction = Begin();
    auto secondTransaction = Begin();
    first->DoAttempt(firstTransaction);
    second->DoAttempt(secondTransaction);
    WaitFor(firstTransaction->Commit())
        .ThrowOnError();
    EXPECT_FALSE(WaitFor(secondTransaction->Commit()).IsOK());
    auto audit = Read("failed_messages");
    EXPECT_EQ(FromUnversionedValue<ui64>(audit->GetRows()[0][audit->GetSchema()->GetColumnIndexOrThrow("replay_attempts")]), 1u);
}

TEST_W(TFailedMessageActionsTest, RepairCompletionRechecksRequestAndAuditOnEveryAttempt)
{
    QueueRepair();
    auto reader = CreateRepairedMessagesStore();
    auto messages = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    auto batch = CreateRetryableTransaction();
    reader->Confirm(batch, messages, TInstant::MilliSeconds(123456));
    auto attempt = Begin();
    batch->DoAttempt(attempt);
    WaitFor(attempt->Abort())
        .ThrowOnError();

    PatchRow("repaired_messages", "event_timestamp", MakeUnversionedUint64Value(99));
    auto failed = Snapshot("failed_messages");
    auto repaired = Snapshot("repaired_messages");
    EXPECT_THROW_THAT(batch->DoAttempt(Begin()), testing::HasSubstr("Repair changed before epoch commit"));
    EXPECT_EQ(Snapshot("failed_messages"), failed);
    EXPECT_EQ(Snapshot("repaired_messages"), repaired);

    PatchRow("repaired_messages", "event_timestamp", MakeUnversionedUint64Value(messages[0]->EventTimestamp.Underlying()));
    PatchRow("failed_messages", "replay_status", MakeUnversionedStringValue("Discarded"));
    failed = Snapshot("failed_messages");
    repaired = Snapshot("repaired_messages");
    EXPECT_THROW_THAT(batch->DoAttempt(Begin()), testing::HasSubstr("Repair audit changed before epoch commit"));
    EXPECT_EQ(Snapshot("failed_messages"), failed);
    EXPECT_EQ(Snapshot("repaired_messages"), repaired);
}

TEST_W(TFailedMessageActionsTest, MixedRepairOutcomesAndOrdinaryCaptureCommitTogether)
{
    const auto firstId = Argument_.MessageId;
    QueueRepair();
    Argument_.MessageId = TMessageId("second");
    Argument_.StreamId = TStreamId("second_input");
    CloneFailure(*Argument_.StreamId, *Argument_.Key, Argument_.MessageId, /*resetAction*/ true);
    QueueRepair();
    auto reader = CreateRepairedMessagesStore(/*partition*/ nullptr, {TStreamId("input"), TStreamId("second_input")});
    auto first = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    auto second = WaitFor(reader->Read(TStreamId("second_input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(first.size(), 1u);
    ASSERT_EQ(second.size(), 1u);
    const std::vector<TInputMessageConstPtr> messages{first[0], second[0]};
    const auto& failedMessage = messages[0];
    std::vector<TFailedMessage> captures{
        {failedMessage, TError("Repeated failure")},
        {failedMessage, TError("Duplicate capture")},
    };
    auto failures = FailureWriter_->Prepare(TPartitionId(TGuid::Create()), TSystemTimestamp(100), captures);
    ASSERT_EQ(failures.size(), 1u);
    auto ordinaryMessage = static_cast<const TMessage&>(*messages[1]);
    ordinaryMessage.MessageId = TMessageId("unrelated");
    auto ordinary = New<TInputMessage>(std::move(ordinaryMessage), messages[1]->Key);
    auto batch = CreateRetryableTransaction();
    const auto replayAt = TInstant::MilliSeconds(123456);
    reader->Confirm(batch, messages, replayAt, failures);
    FailureWriter_->Register(Argument_.ComputationId, TPartitionId(TGuid::Create()), TSystemTimestamp(100), {{ordinary, TError("Ordinary failure")}});
    FailureWriter_->Sync(batch);
    auto before = Snapshot("failed_messages");
    auto requests = Snapshot("repaired_messages");
    auto transaction = Begin();
    batch->DoAttempt(transaction);
    WaitFor(transaction->Abort())
        .ThrowOnError();
    EXPECT_EQ(Snapshot("failed_messages"), before);
    EXPECT_EQ(Snapshot("repaired_messages"), requests);
    transaction = Begin();
    batch->DoAttempt(transaction);
    WaitFor(transaction->Commit())
        .ThrowOnError();
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
    auto audit = Read("failed_messages");
    ASSERT_EQ(audit->GetRows().Size(), 3u);
    for (auto row : audit->GetRows()) {
        auto field = [&] (const char* name) {
            return row[audit->GetSchema()->GetColumnIndexOrThrow(name)];
        };
        const auto messageId = FromUnversionedValue<TMessageId>(field("message_id"));
        if (messageId == failedMessage->MessageId) {
            EXPECT_EQ(FromUnversionedValue<std::string>(field("replay_status")), "Failed");
            EXPECT_EQ(FromUnversionedValue<std::string>(field("payload")), failures[0].Payload);
            EXPECT_EQ(FromUnversionedValue<TStreamSpecId>(field("stream_spec_id")), failures[0].StreamSpecId);
            EXPECT_EQ(FromUnversionedValue<ui64>(field("event_timestamp")), failedMessage->EventTimestamp.Underlying());
            EXPECT_EQ(FromUnversionedValue<ui64>(field("failed_at")), 100'000u);
            EXPECT_EQ(ConvertToNode(FromUnversionedValue<TYsonString>(field("diagnostic")))->AsMap()->GetChildValueOrThrow<TError>("error").GetMessage(), "Repeated failure");
        } else if (messageId == ordinary->MessageId) {
            EXPECT_EQ(field("replay_status").Type, EValueType::Null);
            EXPECT_EQ(FromUnversionedValue<ui64>(field("replay_attempts")), 0u);
            continue;
        } else {
            EXPECT_TRUE(messageId == firstId || messageId == Argument_.MessageId);
            EXPECT_EQ(FromUnversionedValue<std::string>(field("replay_status")), "Repaired");
        }
        EXPECT_EQ(FromUnversionedValue<ui64>(field("replay_attempts")), 1u);
        EXPECT_EQ(FromUnversionedValue<ui64>(field("replay_at")), replayAt.MilliSeconds());
    }
    // Only computation and message ID are required when starting a new repair after Failed.
    Argument_.MessageId = failedMessage->MessageId;
    Argument_.StreamId.reset();
    Argument_.Key.reset();
    QueueRepair();
    EXPECT_EQ(Read("repaired_messages")->GetRows().Size(), 1u);
}

TEST_W(TFailedMessageActionsTest, RecapturedMessageCanBeRepairedAgainWithIdenticalPayload)
{
    QueueRepair();
    auto reader = CreateRepairedMessagesStore();
    auto original = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(original.size(), 1u);
    auto failed = CreateRetryableTransaction();
    auto failures = FailureWriter_->Prepare(
        TPartitionId(TGuid::Create()),
        TSystemTimestamp(100),
        {{original[0], TError("Failed again")}});
    reader->Confirm(failed, original, TInstant::MilliSeconds(123456), failures);
    auto transaction = Begin();
    failed->DoAttempt(transaction);
    WaitFor(transaction->Commit())
        .ThrowOnError();
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
    QueueRepair();
    auto queued = Snapshot("failed_messages");
    QueueRepair();
    EXPECT_EQ(Snapshot("failed_messages"), queued);
    auto fresh = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(fresh.size(), 1u);
    auto complete = CreateRetryableTransaction();
    reader->Confirm(complete, fresh, TInstant::MilliSeconds(123458));
    transaction = Begin();
    complete->DoAttempt(transaction);
    WaitFor(transaction->Commit())
        .ThrowOnError();
    auto rows = Read("failed_messages");
    EXPECT_EQ(FromUnversionedValue<ui64>(rows->GetRows()[0][rows->GetSchema()->GetColumnIndexOrThrow("replay_attempts")]), 2u);
}

TEST_W(TFailedMessageActionsTest, RecapturedMessageAllowsDiscard)
{
    QueueRepair();
    auto reader = CreateRepairedMessagesStore();
    auto messages = WaitFor(reader->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    auto batch = CreateRetryableTransaction();
    auto failures = FailureWriter_->Prepare(
        TPartitionId(TGuid::Create()),
        TSystemTimestamp(100),
        {{messages[0], TError("Failed again")}});
    reader->Confirm(batch, messages, TInstant::MilliSeconds(123456), failures);
    auto transaction = Begin();
    batch->DoAttempt(transaction);
    WaitFor(transaction->Commit())
        .ThrowOnError();
    Argument_.Payload.reset();
    transaction = Begin();
    EXPECT_EQ(Apply(transaction, /*repair*/ false), "Discarded");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
}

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
    Argument_.Payload = MakeRepairPayload(7, "fixed");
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
    Argument_.Payload = MakeRepairPayload(7, "different");
    EXPECT_THROW(Apply(Begin()), TErrorException);
    EXPECT_EQ(Snapshot("failed_messages"), audit);
    EXPECT_EQ(Snapshot("repaired_messages"), request);
}

TEST_W(TFailedMessageActionsTest, QueuesCapturedBytesUnchanged)
{
    auto failures = Read("failed_messages");
    auto payloadColumn = failures->GetSchema()->GetColumnIndexOrThrow("payload");
    Argument_.Payload = FromUnversionedValue<std::string>(failures->GetRows()[0][payloadColumn]);
    QueueRepair();

    auto repairs = Read("repaired_messages");
    ASSERT_EQ(repairs->GetRows().Size(), 1u);
    EXPECT_EQ(FromUnversionedValue<std::string>(repairs->GetRows()[0][repairs->GetSchema()->GetColumnIndexOrThrow("payload")]), *Argument_.Payload);
}

TEST_W(TFailedMessageActionsTest, InvalidPayloadAndKeyDoNotChangeEitherTable)
{
    auto before = Snapshot("failed_messages");
    auto key = MakeUnversionedUint64Value(7);
    auto value = MakeUnversionedStringValue("fixed");
    for (const auto& payload : {
            MakeRepairPayload(8, "fixed"),
            SerializePayload({key, MakeUnversionedInt64Value(42)}),
            SerializePayload({key, value, value}),
            SerializePayload({key}),
            MakeRepairPayload(7, "fixed") + "trailing",
            MakeRepairPayload(7, "fixed").substr(0, 6),
            std::string(1, static_cast<char>(0xff)),
         }) {
        Argument_.Payload = payload;
        auto transaction = Begin();
        EXPECT_THROW(Apply(transaction), std::exception);
        WaitFor(transaction->Abort())
            .ThrowOnError();
    }
    Argument_.Payload = MakeRepairPayload(7, "fixed");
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

TEST_W(TFailedMessageActionsTest, OversizedRepairDoesNotChangeEitherTable)
{
    std::string value(MaxStringValueLength - 64, 'x');
    TMessageBuilder builder(*Argument_.StreamId, Storage_->GetSchema(TStreamSpecId(1)));
    builder.SetMessageId(Argument_.MessageId);
    builder.Payload().Set(ui64(7), 0);
    builder.Payload().Set(value, 1);
    auto message = builder.Finish();
    auto payload = ToProto<TProtobufString>(message.Payload);
    ASSERT_LT(std::ssize(payload), MaxStringValueLength);
    message.Payload = NYT::FromProto<TPayload>(payload);
    ASSERT_GT(GetMessageByteSize(message), MaxStringValueLength);

    auto setPayload = [&] {
        Argument_.Payload = MakeRepairPayload(7, value);
    };
    setPayload();
    auto failed = Snapshot("failed_messages");
    auto repaired = Snapshot("repaired_messages");
    auto transaction = Begin();
    EXPECT_THROW_THAT(Apply(transaction), testing::HasSubstr("Repair message is too big"));
    WaitFor(transaction->Commit())
        .ThrowOnError();
    EXPECT_EQ(Snapshot("failed_messages"), failed);
    EXPECT_EQ(Snapshot("repaired_messages"), repaired);

    value.resize(value.size() - 4_KB);
    setPayload();
    QueueRepair();
    auto messages = WaitFor(CreateRepairedMessagesStore()->Read(*Argument_.StreamId, 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(GetColumnValue<std::string>(*messages[0], "value"), value);
}

TEST_W(TFailedMessageActionsTest, MissingNullableColumnRequiresExplicitNull)
{
    auto before = Snapshot("failed_messages");
    Argument_.Payload = SerializePayload({MakeUnversionedUint64Value(7)});
    auto transaction = Begin();
    EXPECT_THROW_THAT(Apply(transaction), testing::HasSubstr("column count mismatch"));
    WaitFor(transaction->Abort())
        .ThrowOnError();
    EXPECT_EQ(Snapshot("failed_messages"), before);
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());

    Argument_.Payload = SerializePayload({MakeUnversionedUint64Value(7), MakeUnversionedNullValue()});
    transaction = Begin();
    EXPECT_EQ(Apply(transaction), "Queued");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    auto queued = Snapshot("repaired_messages");
    auto audit = Snapshot("failed_messages");
    Argument_.Payload = SerializePayload({MakeUnversionedUint64Value(7), MakeUnversionedNullValue()});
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

TEST_W(TFailedMessageActionsComplexPayloadTest, RepeatedComplexPayloadIsStoredVerbatim)
{
    Argument_.Payload = SerializePayload({
        MakeUnversionedUint64Value(7),
        MakeUnversionedStringValue("fixed"),
        MakeUnversionedCompositeValue(R"(["x";])"),
        MakeUnversionedAnyValue("{z=1;a=2;}"),
    });
    auto transaction = Begin();
    EXPECT_EQ(Apply(transaction), "Queued");
    WaitFor(transaction->Commit())
        .ThrowOnError();
    auto queued = Snapshot("repaired_messages");
    auto audit = Snapshot("failed_messages");

    auto rows = Read("repaired_messages");
    EXPECT_EQ(FromUnversionedValue<std::string>(rows->GetRows()[0][rows->GetSchema()->GetColumnIndexOrThrow("payload")]), *Argument_.Payload);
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
    Argument_.Payload = MakeRepairPayload(7, "fixed");
    EXPECT_THROW(Apply(Begin()), TErrorException);
    EXPECT_TRUE(Read("repaired_messages")->GetRows().Empty());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
