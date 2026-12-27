#include <yt/yt/flow/extensions/static_table_export/group_by_system_timestamp/writer_resource.h>

#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/unittests/mock/transaction.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <algorithm>
#include <array>
#include <atomic>

namespace NYT::NFlow {
namespace {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;
using namespace NYson;
using namespace testing;

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 FencedWindow = 120;
constexpr ui64 DelayedWindow = 130;
constexpr ui64 IndependentWindow = 140;
const auto TestTimeout = TDuration::Seconds(20);

TStaticTableExportParametersPtr MakeExportParameters()
{
    return ConvertTo<TStaticTableExportParametersPtr>(TYsonString(TStringBuf(
        R"({output_directory="//tmp/export";window_period="10s";closure_delta="1s";max_unpublished_window_count=6;writer_resource_id=Writer})")));
}

TStaticTableExportWriterResourcePtr MakeWriter(
    TStaticTableExportWriterStoragePtr storage,
    i64 maxUnwrittenDataWeight = 256_MB,
    i64 maxParsedDataWeight = 2_GB)
{
    auto context = New<TResourceContext>();
    context->ResourceSpec = New<TResourceSpec>();
    context->ResourceSpec->ResourceClassName = TypeName<TStaticTableExportWriterResource>();
    // Explicit handoff closes streams instead of a wall-clock timeout.
    context->ResourceSpec->Parameters = ConvertToNode(TYsonString(Format(R"({idle_flush_period="1h";max_stream_age="2h";retry_backoff="1ms";max_unwritten_data_weight=%v;max_parsed_data_weight=%v})",
        maxUnwrittenDataWeight,
        maxParsedDataWeight)))
        ->AsMap();
    auto dynamicContext = New<TDynamicResourceContext>();
    dynamicContext->DynamicResourceSpec = New<TDynamicResourceSpec>();
    return New<TStaticTableExportWriterResource>(context, dynamicContext, std::move(storage));
}

class TControlledStorage
    : public TStaticTableExportWriterStorage
{
public:
    const TPromise<void> CommitStarted = NewPromise<void>();
    const TPromise<void> ContinueCommit = NewPromise<void>();
    const TPromise<void> StaleWriteStarted = NewPromise<void>();
    const TPromise<void> ContinueStaleWrite = NewPromise<void>();
    const TPromise<void> ReplacementWriteStarted = NewPromise<void>();
    const TPromise<void> ContinueReplacementWrite = NewPromise<void>();
    const TPromise<void> ProbeOpened = NewPromise<void>();
    const TPromise<void> DelayedStreamReopened = NewPromise<void>();

    bool DelayWrites = false;

    TControlledStorage()
        : TStaticTableExportWriterStorage(
            /*client*/ nullptr,
            MakeExportParameters(),
            New<TTableSchema>(),
            /*owner*/ nullptr,
            "test",
            /*tableWriterConfig*/ nullptr,
            /*tableWriterCount*/ 1,
            /*profiler*/ {})
    { }

    TStaticTableExportProgressPtr ReadProgress() override
    {
        auto progress = New<TStaticTableExportProgress>();
        progress->ClosedThrough = 100;
        return progress;
    }

    std::pair<TStaticTableExportProgressPtr, TStaticTableExportCursors> Claim(
        std::span<const TStaticTableExportClaim> claims,
        TDuration /*timeout*/) override
    {
        auto guard = Guard(Lock_);
        std::vector<int> indexes;
        for (const auto& claim : claims) {
            auto& cursor = Cursors_[claim.Partition];
            if (!cursor) {
                cursor = New<TStaticTableExportCursor>();
            }

            cursor->Generation = std::max(cursor->Generation, claim.Generation);
            indexes.push_back(claim.Partition);
        }

        return {ReadProgress(), CopyCursors(indexes)};
    }

    TStaticTableExportCursors ReadCursors(const std::vector<int>& partitions, TDuration /*timeout*/) override
    {
        auto guard = Guard(Lock_);
        for (const auto& stream : FailedCommits_) {
            EXPECT_TRUE(AbortedStreams_.contains(stream));
        }

        return CopyCursors(partitions);
    }

    std::pair<TStaticTableExportWindowStreamPtr, TStaticTableExportProgressPtr> OpenStream(
        ui64 window,
        TDuration /*timeout*/,
        TInstant /*deadline*/) override
    {
        auto transaction = New<NiceMock<NApi::TMockTransaction>>();
        ON_CALL(*transaction, Abort(_)).WillByDefault(Return(OKFuture));
        auto stream = New<TStaticTableExportWindowStream>(window, transaction);
        auto guard = Guard(Lock_);
        Streams_.emplace(stream, TStream{.Window = window});
        if (++OpenCounts_[window] == 2 && window == DelayedWindow) {
            DelayedStreamReopened.TrySet();
        }

        if (window == IndependentWindow) {
            ProbeOpened.TrySet();
        }

        return {stream, ReadProgress()};
    }

    void WriteStream(
        const TStaticTableExportWindowStreamPtr& stream,
        const TNameTablePtr& /*nameTable*/,
        std::span<const TSharedRange<TUnversionedRow>> ranges,
        TDuration /*timeout*/,
        bool /*backlogged*/) override
    {
        TPromise<void> resume;
        {
            auto guard = Guard(Lock_);
            auto& state = GetOrCrash(Streams_, stream);
            for (const auto& range : ranges) {
                for (auto row : range) {
                    state.Rows.push_back(row[0].Data.Int64);
                    ++WrittenRows_;
                }
            }

            if (DelayWrites && state.Window == DelayedWindow) {
                if (StaleWriteStarted.TrySet()) {
                    resume = ContinueStaleWrite;
                } else {
                    EXPECT_TRUE(ReplacementWriteStarted.TrySet());
                    resume = ContinueReplacementWrite;
                }
            }

            for (const auto& [count, promise] : WriteWaiters_) {
                if (WrittenRows_ >= count) {
                    promise.TrySet();
                }
            }
        }

        if (resume) {
            WaitFor(resume.ToFuture().WithTimeout(TestTimeout))
                .ThrowOnError();
        }
    }

    void CloseStream(const TStaticTableExportWindowStreamPtr& /*stream*/, TDuration /*timeout*/) override
    { }

    TStaticTableExportCursors CommitStream(
        const TStaticTableExportWindowStreamPtr& stream,
        std::span<const TStaticTableExportDelta> deltas,
        ui64 /*closedThrough*/,
        TDuration /*backoff*/) override
    {
        if (CommitStarted.TrySet()) {
            WaitFor(ContinueCommit.ToFuture().WithTimeout(TestTimeout))
                .ThrowOnError();
        }

        auto guard = Guard(Lock_);
        auto& state = GetOrCrash(Streams_, stream);
        std::vector<int> indexes;
        for (const auto& delta : deltas) {
            indexes.push_back(delta.Partition);
        }

        CommitPartitions_[state.Window].push_back(indexes);
        for (const auto& delta : deltas) {
            if (GetOrCrash(Cursors_, delta.Partition)->Generation != delta.Generation) {
                FailedCommits_.insert(stream);
            }

            THROW_ERROR_EXCEPTION_UNLESS(GetOrCrash(Cursors_, delta.Partition)->Generation == delta.Generation, "Partition is fenced");
        }

        for (const auto& delta : deltas) {
            auto& cursor = GetOrCrash(Cursors_, delta.Partition);
            cursor->NextOffset = delta.NextOffset;
            cursor->HighestWindow = state.Window;
        }

        CommittedRows_.insert(CommittedRows_.end(), state.Rows.begin(), state.Rows.end());
        return CopyCursors(indexes);
    }

    void AbortStream(const TStaticTableExportWindowStreamPtr& stream) override
    {
        auto guard = Guard(Lock_);
        AbortedStreams_.insert(stream);
        ++AbortCounts_[GetOrCrash(Streams_, stream).Window];
    }

    void CheckDelayedWriteResult()
    {
        auto guard = Guard(Lock_);
        EXPECT_EQ(OpenCounts_[DelayedWindow], 2);
        EXPECT_EQ(AbortCounts_[DelayedWindow], 1);
        EXPECT_EQ(CommitPartitions_[DelayedWindow], (std::vector<std::vector<int>>{{1}}));
        EXPECT_EQ(OpenCounts_[IndependentWindow], 1);
        EXPECT_EQ(AbortCounts_[IndependentWindow], 0);
        EXPECT_EQ(GetOrCrash(Cursors_, 0)->NextOffset, 0);
        EXPECT_EQ(GetOrCrash(Cursors_, 1)->NextOffset, 1);
        EXPECT_EQ(GetOrCrash(Cursors_, 2)->NextOffset, 1);
        std::sort(CommittedRows_.begin(), CommittedRows_.end());
        EXPECT_EQ(CommittedRows_, (std::vector<i64>{1, 2}));
    }

    void Fence(int partition)
    {
        auto guard = Guard(Lock_);
        GetOrCrash(Cursors_, partition)->Generation = TUniqueSeqNo(2);
    }

    TFuture<void> WhenWritten(int count)
    {
        auto guard = Guard(Lock_);
        auto promise = NewPromise<void>();
        if (WrittenRows_ >= count) {
            promise.Set();
        } else {
            WriteWaiters_.emplace_back(count, promise);
        }

        return promise.ToFuture();
    }

    void CheckResult(bool sharedWindow, ui64 otherWindow)
    {
        auto guard = Guard(Lock_);
        EXPECT_EQ(OpenCounts_[FencedWindow], sharedWindow ? 2 : 1);
        EXPECT_EQ(CommitPartitions_[FencedWindow], sharedWindow ? (std::vector<std::vector<int>>{{0, 1}, {1}}) : (std::vector<std::vector<int>>{{0}}));
        if (!sharedWindow) {
            EXPECT_EQ(OpenCounts_[otherWindow], 1);
            EXPECT_EQ(AbortCounts_[otherWindow], 0);
        }

        EXPECT_EQ(OpenCounts_[IndependentWindow], 1);
        EXPECT_EQ(AbortCounts_[IndependentWindow], 0);
        EXPECT_EQ(CommitPartitions_[IndependentWindow], (std::vector<std::vector<int>>{{2}}));
        EXPECT_EQ(GetOrCrash(Cursors_, 0)->NextOffset, 0);
        EXPECT_EQ(GetOrCrash(Cursors_, 1)->NextOffset, 1);
        EXPECT_EQ(GetOrCrash(Cursors_, 2)->NextOffset, 1);
        std::sort(CommittedRows_.begin(), CommittedRows_.end());
        EXPECT_EQ(CommittedRows_, (std::vector<i64>{1, 2}));
    }

private:
    struct TStream
    {
        ui64 Window = 0;
        std::vector<i64> Rows;
    };

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    TStaticTableExportCursors Cursors_;
    THashMap<TStaticTableExportWindowStreamPtr, TStream> Streams_;
    THashSet<TStaticTableExportWindowStreamPtr> FailedCommits_;
    THashSet<TStaticTableExportWindowStreamPtr> AbortedStreams_;
    std::map<ui64, int> OpenCounts_;
    std::map<ui64, int> AbortCounts_;
    std::map<ui64, std::vector<std::vector<int>>> CommitPartitions_;
    std::vector<i64> CommittedRows_;
    int WrittenRows_ = 0;
    std::vector<std::pair<int, TPromise<void>>> WriteWaiters_;

    TStaticTableExportCursors CopyCursors(const std::vector<int>& indexes)
    {
        TStaticTableExportCursors result;
        for (int index : indexes) {
            auto cursor = New<TStaticTableExportCursor>();
            cursor->Generation = GetOrCrash(Cursors_, index)->Generation;
            cursor->NextOffset = GetOrCrash(Cursors_, index)->NextOffset;
            cursor->HighestWindow = GetOrCrash(Cursors_, index)->HighestWindow;
            result.emplace(index, std::move(cursor));
        }

        return result;
    }
};

DEFINE_REFCOUNTED_TYPE(TControlledStorage)

class TStaticTableExportWriterTest
    : public TestWithParam<bool>
{ };

TEST_P(TStaticTableExportWriterTest, FencingPreservesOtherParticipants)
{
    const bool sharedWindow = GetParam();
    const ui64 otherWindow = sharedWindow ? FencedWindow : 130;
    auto storage = New<TControlledStorage>();
    auto releaseCommit = Finally([storage] {
        storage->ContinueCommit.TrySet();
    });
    auto resource = MakeWriter(storage);
    auto pool = New<TActionQueue>("ExportTest");
    auto schema = New<TTableSchema>(std::vector<TColumnSchema>{{"partition", EValueType::Int64}});
    auto spec = New<TStreamSpec>();
    spec->Schema = schema;
    auto specs = New<TStreamSpecs>(THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>>{
        {TStreamId("test"), {{TStreamSpecId(1), spec}}},
    });
    auto specStorage = New<TComputationStreamSpecStorage>(specs, schema, /*converterCache*/ nullptr);
    std::vector<IStaticTableExportParticipantPtr> participants;
    auto acknowledgements = std::make_shared<std::array<std::atomic<int>, 3>>();
    for (int partition = 0; partition < 3; ++partition) {
        TStaticTableExportBinding binding{
            .Parameters = MakeExportParameters(),
            .Schema = schema,
            .Owner = ConvertToNode(TYsonString(TStringBuf("{}"))),
            .SourceIdentity = "test",
            .ParseRows = [] (const TOutputMessageConstPtr& /*message*/, const TNameTablePtr& /*nameTable*/, int partition) {
                auto buffer = New<TRowBuffer>();
                auto row = buffer->AllocateUnversioned(1);
                row[0] = MakeUnversionedInt64Value(partition);
                return TStaticTableExportParsedRows{
                    .Rows = MakeSharedRange(std::vector<TUnversionedRow>{row}, buffer),
                };
            },
        };
        participants.push_back(resource->RegisterPartition(
            std::move(binding),
            {.Partition = partition, .Generation = TUniqueSeqNo(1)},
            pool->GetInvoker()));
        const std::array windows{FencedWindow, otherWindow, IndependentWindow};
        const auto timestamp = TSystemTimestamp(windows[partition]);
        TMessageBuilder builder(TStreamId("test"), schema);
        builder.SetMessageId(TMessageId(std::to_string(partition)));
        builder.SetSystemTimestamp(timestamp);
        builder.SetEventTimestamp(timestamp);
        builder.SetAlignmentTimestamp(timestamp);
        builder.Payload().Set<i64>(partition, "partition");
        auto message = New<TOutputMessage>(builder.Finish(), specStorage);
        participants.back()->Enqueue(
            {.Offset = 0, .WriteTimestamp = timestamp},
            message,
            TOnDistributedCallback::FromCallback([acknowledgements, partition] {
                ++(*acknowledgements)[partition];
            }));
    }

    WaitFor(storage->WhenWritten(3).WithTimeout(TestTimeout))
        .ThrowOnError();
    auto futureFencedHandoff = participants[0]->PrepareForHandoff();
    WaitFor(storage->CommitStarted.ToFuture().WithTimeout(TestTimeout))
        .ThrowOnError();
    storage->Fence(0);
    storage->ContinueCommit.Set();
    auto fencedError = WaitFor(futureFencedHandoff.WithTimeout(TestTimeout));
    ASSERT_FALSE(fencedError.IsOK());
    EXPECT_EQ(fencedError.Attributes().Get<ui64>("owner_generation"), 2u);
    for (int partition : {1, 2}) {
        WaitFor(participants[partition]->PrepareForHandoff().WithTimeout(TestTimeout))
            .ThrowOnError();
        EXPECT_NO_THROW(participants[partition]->ThrowOnError());
    }

    EXPECT_EQ((*acknowledgements)[0].load(), 0);
    EXPECT_EQ((*acknowledgements)[1].load(), 1);
    EXPECT_EQ((*acknowledgements)[2].load(), 1);
    storage->CheckResult(sharedWindow, otherWindow);
}

INSTANTIATE_TEST_SUITE_P(Windows, TStaticTableExportWriterTest, Values(false, true));

class TStaticTableExportWriterBudgetTest
    : public Test
{
protected:
    static constexpr i64 ParsedRowWeight = 1_KBs;

    const TIntrusivePtr<TControlledStorage> Storage_ = New<TControlledStorage>();
    const TActionQueuePtr Pool_ = New<TActionQueue>("ExportBudgetTest");
    const std::shared_ptr<std::array<std::atomic<int>, 3>> Acknowledgements_ =
        std::make_shared<std::array<std::atomic<int>, 3>>();

    TTableSchemaPtr Schema_;
    TComputationStreamSpecStoragePtr SpecStorage_;
    TStaticTableExportWriterResourcePtr Resource_;
    std::vector<IStaticTableExportParticipantPtr> Participants_;

    void SetUp() override
    {
        Schema_ = New<TTableSchema>(std::vector<TColumnSchema>{
            {"partition", EValueType::Int64},
            {"padding", EValueType::String},
        });
        auto spec = New<TStreamSpec>();
        spec->Schema = Schema_;
        auto specs = New<TStreamSpecs>(THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>>{
            {TStreamId("test"), {{TStreamSpecId(1), spec}}},
        });
        SpecStorage_ = New<TComputationStreamSpecStorage>(specs, Schema_, /*converterCache*/ nullptr);
    }

    void TearDown() override
    {
        Storage_->ContinueCommit.TrySet();
        Storage_->ContinueStaleWrite.TrySet();
        Storage_->ContinueReplacementWrite.TrySet();
    }

    IStaticTableExportParticipantPtr RegisterPartition(int partition, TStaticTableExportRowParser parseRows = ParseRows)
    {
        TStaticTableExportBinding binding{
            .Parameters = MakeExportParameters(),
            .Schema = Schema_,
            .Owner = ConvertToNode(TYsonString(TStringBuf("{}"))),
            .SourceIdentity = "test",
            .ParseRows = std::move(parseRows),
        };
        return Resource_->RegisterPartition(
            std::move(binding),
            {.Partition = partition, .Generation = TUniqueSeqNo(1)},
            Pool_->GetInvoker());
    }

    void Initialize(i64 maxUnwrittenDataWeight = 256_MBs, TStaticTableExportRowParser parseRows = ParseRows)
    {
        Resource_ = MakeWriter(Storage_, maxUnwrittenDataWeight, ParsedRowWeight);
        for (int partition = 0; partition < 3; ++partition) {
            Participants_.push_back(RegisterPartition(partition, parseRows));
        }

        WaitForPredicate([&] {
            return std::ranges::all_of(Participants_, [] (const auto& participant) {
                return participant->GetState().Claimed;
            });
        });
    }

    TOutputMessagePtr MakeMessage(int partition, int offset, ui64 window, const std::string& padding = {})
    {
        TMessageBuilder builder(TStreamId("test"), Schema_);
        builder.SetMessageId(TMessageId(std::to_string(offset)));
        builder.SetSystemTimestamp(TSystemTimestamp(window));
        builder.SetEventTimestamp(TSystemTimestamp(window));
        builder.SetAlignmentTimestamp(TSystemTimestamp(window));
        builder.Payload().Set<i64>(partition, "partition");
        builder.Payload().Set<std::string>(padding, "padding");
        return New<TOutputMessage>(builder.Finish(), SpecStorage_);
    }

    void Enqueue(int partition, int offset, ui64 window, TOutputMessageConstPtr message)
    {
        Participants_[partition]->Enqueue(
            {.Offset = offset, .WriteTimestamp = TSystemTimestamp(window)},
            std::move(message),
            TOnDistributedCallback::FromCallback([acknowledgements = Acknowledgements_, partition] {
                ++(*acknowledgements)[partition];
            }));
    }

    void WaitForAdmissionAndIO()
    {
        auto emptyParticipant = RegisterPartition(3);
        // Handoff completes at the end of #DriveStreams(), after the next admission round.
        WaitFor(emptyParticipant->PrepareForHandoff().WithTimeout(TestTimeout))
            .ThrowOnError();
        // The later claim crosses the FIFO I/O invoker after every open submitted by that round.
        auto ioParticipant = RegisterPartition(4);
        WaitForPredicate([&] {
            return ioParticipant->GetState().Claimed;
        });
    }

    void CheckResult()
    {
        for (int partition : {1, 2}) {
            WaitFor(Participants_[partition]->PrepareForHandoff().WithTimeout(TestTimeout))
                .ThrowOnError();
        }

        EXPECT_EQ((*Acknowledgements_)[0].load(), 0);
        EXPECT_EQ((*Acknowledgements_)[1].load(), 1);
        EXPECT_EQ((*Acknowledgements_)[2].load(), 1);
        Storage_->CheckDelayedWriteResult();
    }

    static TStaticTableExportParsedRows ParseRows(const TOutputMessageConstPtr& /*message*/, const TNameTablePtr& /*nameTable*/, int partition)
    {
        auto buffer = New<TRowBuffer>();
        auto row = buffer->AllocateUnversioned(1);
        row[0] = MakeUnversionedInt64Value(partition);
        return {
            .Rows = MakeSharedRange(std::vector<TUnversionedRow>{row}, buffer),
            .MemoryUsage = ParsedRowWeight,
        };
    }
};

TEST_F(TStaticTableExportWriterBudgetTest, StaleWriteKeepsReplayBudget)
{
    Storage_->DelayWrites = true;
    auto survivingMessage = MakeMessage(/*partition*/ 1, /*offset*/ 0, DelayedWindow, std::string(4_KB, 'x'));
    Initialize(survivingMessage->ByteSize);
    Enqueue(/*partition*/ 0, /*offset*/ 0, FencedWindow, MakeMessage(/*partition*/ 0, /*offset*/ 0, FencedWindow));
    WaitFor(Storage_->WhenWritten(1).WithTimeout(TestTimeout))
        .ThrowOnError();
    Enqueue(/*partition*/ 0, /*offset*/ 1, DelayedWindow, MakeMessage(/*partition*/ 0, /*offset*/ 1, DelayedWindow));
    WaitFor(Storage_->StaleWriteStarted.ToFuture().WithTimeout(TestTimeout))
        .ThrowOnError();
    Enqueue(/*partition*/ 1, /*offset*/ 0, DelayedWindow, survivingMessage);
    auto futureHandoff = Participants_[0]->PrepareForHandoff();
    WaitFor(Storage_->CommitStarted.ToFuture().WithTimeout(TestTimeout))
        .ThrowOnError();
    Storage_->Fence(0);
    Storage_->ContinueCommit.Set();
    ASSERT_FALSE(WaitFor(futureHandoff.WithTimeout(TestTimeout)).IsOK());

    // #Enqueue() crosses the writer invoker after #DropPartition() has scheduled replay in the second window.
    Enqueue(/*partition*/ 2, /*offset*/ 0, IndependentWindow, MakeMessage(/*partition*/ 2, /*offset*/ 0, IndependentWindow));
    Storage_->ContinueStaleWrite.Set();
    // The old write must release its parsed rows before the replacement can be parsed and written.
    WaitFor(Storage_->ReplacementWriteStarted.ToFuture().WithTimeout(TestTimeout))
        .ThrowOnError();
    WaitForAdmissionAndIO();
    EXPECT_FALSE(Storage_->ProbeOpened.IsSet());
    Storage_->ContinueReplacementWrite.Set();
    WaitFor(Storage_->ProbeOpened.ToFuture().WithTimeout(TestTimeout))
        .ThrowOnError();
    WaitFor(Storage_->WhenWritten(4).WithTimeout(TestTimeout))
        .ThrowOnError();
    CheckResult();
}

TEST_F(TStaticTableExportWriterBudgetTest, StaleParseReleasesRawReservation)
{
    auto parseStarted = NewPromise<void>();
    auto continueParse = NewPromise<void>();
    auto nextParseStarted = NewPromise<void>();
    auto releaseParse = Finally([continueParse] {
        continueParse.TrySet();
    });
    auto staleMessage = MakeMessage(/*partition*/ 0, /*offset*/ 1, DelayedWindow, std::string(4_KB, 'x'));
    ASSERT_GT(staleMessage->ByteSize - ParsedRowWeight, ParsedRowWeight);
    Initialize(/*maxUnwrittenDataWeight*/ 256_MBs, [parseStarted, continueParse, nextParseStarted] (const TOutputMessageConstPtr& message, const TNameTablePtr& nameTable, int partition) {
        if (partition == 0 && message->SystemTimestamp == TSystemTimestamp(DelayedWindow)) {
            parseStarted.Set();
            WaitFor(continueParse.ToFuture().WithTimeout(TestTimeout))
                .ThrowOnError();
        } else if (partition == 1) {
            nextParseStarted.Set();
        }

        return ParseRows(message, nameTable, partition);
    });
    Enqueue(/*partition*/ 0, /*offset*/ 0, FencedWindow, MakeMessage(/*partition*/ 0, /*offset*/ 0, FencedWindow));
    WaitFor(Storage_->WhenWritten(1).WithTimeout(TestTimeout))
        .ThrowOnError();
    Enqueue(/*partition*/ 0, /*offset*/ 1, DelayedWindow, staleMessage);
    WaitFor(parseStarted.ToFuture().WithTimeout(TestTimeout))
        .ThrowOnError();
    Enqueue(/*partition*/ 1, /*offset*/ 0, DelayedWindow, MakeMessage(/*partition*/ 1, /*offset*/ 0, DelayedWindow));
    auto futureHandoff = Participants_[0]->PrepareForHandoff();
    WaitFor(Storage_->CommitStarted.ToFuture().WithTimeout(TestTimeout))
        .ThrowOnError();
    Storage_->Fence(0);
    Storage_->ContinueCommit.Set();
    ASSERT_FALSE(WaitFor(futureHandoff.WithTimeout(TestTimeout)).IsOK());
    WaitFor(Storage_->DelayedStreamReopened.ToFuture().WithTimeout(TestTimeout))
        .ThrowOnError();
    WaitFor(BIND([] {
    }).AsyncVia(Pool_->GetInvoker())
            .Run()
            .WithTimeout(TestTimeout))
        .ThrowOnError();
    EXPECT_FALSE(nextParseStarted.IsSet());
    // Releasing only the parsed row weight would leave more than the entire parsing budget reserved.
    continueParse.Set();
    ASSERT_TRUE(WaitFor(nextParseStarted.ToFuture().WithTimeout(TestTimeout)).IsOK());
    WaitFor(Storage_->WhenWritten(2).WithTimeout(TestTimeout))
        .ThrowOnError();
    Enqueue(/*partition*/ 2, /*offset*/ 0, IndependentWindow, MakeMessage(/*partition*/ 2, /*offset*/ 0, IndependentWindow));
    WaitFor(Storage_->WhenWritten(3).WithTimeout(TestTimeout))
        .ThrowOnError();
    CheckResult();
}

TEST(TStaticTableExportStorageTest, CommitRejectsFencedGeneration)
{
    auto transaction = New<StrictMock<NApi::TMockTransaction>>();
    ON_CALL(*transaction, LockNode(_, _, _))
        .WillByDefault(Return(MakeFuture(NApi::TLockNodeResult{})));
    auto futureCursors = MakeFuture(TYsonString(TStringBuf("<p_0={generation=2u;next_offset=0;};>{}")));
    ON_CALL(*transaction, GetNode(_, _))
        .WillByDefault(Return(futureCursors));
    {
        InSequence sequence;
        EXPECT_CALL(*transaction, LockNode("//tmp/export/_export_state/partitions", NCypressClient::ELockMode::Shared, Field(&NApi::TLockNodeOptions::AttributeKey, Eq("p_0"))))
            .WillOnce(Return(MakeFuture(NApi::TLockNodeResult{})));
        EXPECT_CALL(*transaction, GetNode("//tmp/export/_export_state/partitions", _))
            .WillOnce(Return(futureCursors));
    }

    EXPECT_CALL(*transaction, Abort(_))
        .WillOnce(Return(OKFuture));
    ON_CALL(*transaction, MultisetAttributesNode(_, _, _))
        .WillByDefault(Return(OKFuture));
    EXPECT_CALL(*transaction, MultisetAttributesNode(_, _, _))
        .Times(0);
    ON_CALL(*transaction, Commit(_))
        .WillByDefault(Return(MakeFuture(NApi::TTransactionCommitResult{})));
    EXPECT_CALL(*transaction, Commit(_))
        .Times(0);
    auto storage = New<TStaticTableExportWriterStorage>(
        /*client*/ nullptr,
        MakeExportParameters(),
        New<TTableSchema>(),
        /*owner*/ nullptr,
        "test",
        /*tableWriterConfig*/ nullptr,
        /*tableWriterCount*/ 1,
        NProfiling::TProfiler());
    auto stream = New<TStaticTableExportWindowStream>(FencedWindow, transaction);
    TStaticTableExportDelta delta;
    delta.Partition = 0;
    delta.Generation = TUniqueSeqNo(1);
    delta.NextOffset = 1;
    const std::array deltas{delta};
    TError error;
    try {
        storage->CommitStream(stream, deltas, /*closedThrough*/ 100, TDuration::MilliSeconds(1));
    } catch (const std::exception& ex) {
        error = TError(ex);
    }

    ASSERT_FALSE(error.IsOK());
    EXPECT_EQ(error.Attributes().Get<ui64>("owner_generation"), 2u);
    EXPECT_EQ(error.Attributes().Get<ui64>("generation"), 1u);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
