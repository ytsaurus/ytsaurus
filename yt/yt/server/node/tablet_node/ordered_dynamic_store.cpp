#include "ordered_dynamic_store.h"

#include "automaton.h"
#include "config.h"
#include "hunk_lock_manager.h"
#include "hunks_serialization.h"
#include "serialize.h"
#include "tablet.h"

#include <yt/yt/server/lib/tablet_node/proto/tablet_manager.pb.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/table_client/cached_versioned_chunk_meta.h>
#include <yt/yt/ytlib/table_client/chunk_state.h>
#include <yt/yt/ytlib/table_client/hunks.h>
#include <yt/yt/ytlib/table_client/performance_counters.h>
#include <yt/yt/ytlib/table_client/schemaless_chunk_writer.h>
#include <yt/yt/ytlib/table_client/schemaful_chunk_reader.h>

#include <yt/yt/ytlib/chunk_client/chunk_reader.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_options.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>
#include <yt/yt/ytlib/chunk_client/config.h>
#include <yt/yt/ytlib/chunk_client/memory_reader.h>
#include <yt/yt/ytlib/chunk_client/memory_writer.h>

#include <yt/yt_proto/yt/client/chunk_client/proto/chunk_meta.pb.h>
#include <yt/yt_proto/yt/client/chunk_client/proto/chunk_spec.pb.h>

#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_batch.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/unversioned_reader.h>
#include <yt/yt/client/table_client/unversioned_writer.h>

#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <library/cpp/yt/memory/chunked_memory_pool.h>

#include <util/generic/cast.h>

#include <algorithm>

namespace NYT::NTabletNode {

using namespace NYTree;
using namespace NYson;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NHydra;

using NChunkClient::NProto::TChunkMeta;
using NChunkClient::NProto::TDataStatistics;

////////////////////////////////////////////////////////////////////////////////

struct TOrderedDynamicStoreReaderPoolTag
{ };

////////////////////////////////////////////////////////////////////////////////

namespace {

TUnversionedValue* FindValueById(TMutableUnversionedValueRange row, ui16 id)
{
    auto it = std::lower_bound(
        row.Begin(),
        row.End(),
        id,
        [] (const TUnversionedValue& value, ui16 id) {
            return value.Id < id;
        });
    return it != row.End() && it->Id == id ? &*it : nullptr;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TOrderedDynamicStore::TReader
    : public ISchemafulUnversionedReader
{
public:
    TReader(
        TOrderedDynamicStorePtr store,
        int tabletIndex,
        i64 lowerRowIndex,
        i64 upperRowIndex,
        TTimestamp timestamp,
        const std::optional<TColumnFilter>& optionalColumnFilter,
        EInitialQueryKind initialQueryKind,
        IMemoryUsageTrackerPtr memoryUsageTracker)
        : Store_(std::move(store))
        , TabletIndex_(tabletIndex)
        , LowerRowIndex_(lowerRowIndex)
        , UpperRowIndex_(upperRowIndex)
        , Timestamp_(timestamp)
        , InitialQueryKind_(initialQueryKind)
        , MemoryUsageTracker_(std::move(memoryUsageTracker))
        , Logger(Store_->Logger)
        , OptionalColumnFilter_(optionalColumnFilter)
        , CurrentRowIndex_(std::max(lowerRowIndex, Store_->GetStartingRowIndex()))
    {
        if (!OptionalColumnFilter_) {
            // For flushes and snapshots only.
            return;
        }

        if (OptionalColumnFilter_->IsUniversal()) {
            TColumnFilter::TIndexes columnFilterIndexes;
            // +2 is for (tablet_index, row_index).
            for (int id = 0; id < Store_->Schema_->GetColumnCount() + 2; ++id) {
                columnFilterIndexes.push_back(id);
            }
            OptionalColumnFilter_.emplace(std::move(columnFilterIndexes));
        }

        PrepareBarrierFuture();
    }

    IUnversionedRowBatchPtr Read(const TRowBatchReadOptions& options) override
    {
        switch (State_) {
            case EState::Created:
                if (BarrierFuture_) {
                    State_ = EState::WaitingForBarrier;
                    YT_TLOG_DEBUG("Started waiting for prepared transactions to commit");
                    return CreateEmptyUnversionedRowBatch();
                }
                State_ = EState::Reading;
                break;

            case EState::WaitingForBarrier:
                YT_VERIFY(BarrierFuture_.GetOrCrash().IsOK());
                AdjustUpperRowIndex();
                YT_TLOG_DEBUG("Finished waiting for prepared transactions to commit")
                    .With("UpperRowIndex", UpperRowIndex_);
                BarrierFuture_.Reset();
                State_ = EState::Reading;
                break;

            case EState::Reading:
                break;

            default:
                YT_ABORT();
        }

        auto rowBuffer = New<TRowBuffer>(
            TOrderedDynamicStoreReaderPoolTag(),
            TChunkedMemoryPool::DefaultStartChunkSize,
            MemoryUsageTracker_);

        std::vector<TUnversionedRow> rows;
        rows.reserve(options.MaxRowsPerRead);

        i64 dataWeight = 0;
        while (CurrentRowIndex_ < UpperRowIndex_ &&
           std::ssize(rows) < options.MaxRowsPerRead &&
           dataWeight < options.MaxDataWeightPerRead)
        {
            auto row = CaptureRow(Store_->GetRow(CurrentRowIndex_), rowBuffer);
            rows.push_back(row);
            dataWeight += NTableClient::GetDataWeightAfterHunkDecoding(row, Store_->Schema_);
            ++CurrentRowIndex_;
        }
        if (rows.empty()) {
            return nullptr;
        }
        RowCount_ += rows.size();
        DataWeight_ += dataWeight;

        return CreateBatchFromUnversionedRows(MakeSharedRange(std::move(rows), std::move(rowBuffer), Store_));
    }

    TFuture<void> GetReadyEvent() const override
    {
        YT_VERIFY(BarrierFuture_);
        return BarrierFuture_;
    }

    TDataStatistics GetDataStatistics() const override
    {
        TDataStatistics dataStatistics;
        dataStatistics.set_row_count(RowCount_);
        dataStatistics.set_data_weight(DataWeight_);
        return dataStatistics;
    }

    TCodecStatistics GetDecompressionStatistics() const override
    {
        return TCodecStatistics();
    }

    bool IsFetchingCompleted() const override
    {
        return false;
    }

    std::vector<TChunkId> GetFailedChunkIds() const override
    {
        return {};
    }

private:
    const TOrderedDynamicStorePtr Store_;
    const int TabletIndex_;
    const i64 LowerRowIndex_;
    i64 UpperRowIndex_;
    const TTimestamp Timestamp_;
    const EInitialQueryKind InitialQueryKind_;
    const IMemoryUsageTrackerPtr MemoryUsageTracker_;

    const NLogging::TLogger& Logger;

    std::optional<TColumnFilter> OptionalColumnFilter_;

    enum class EState
    {
        Created,
        WaitingForBarrier,
        Reading,
    };

    EState State_ = EState::Created;
    TFuture<void> BarrierFuture_;

    i64 CurrentRowIndex_;
    i64 RowCount_ = 0;
    i64 DataWeight_ = 0;


    i64 GetEndingRowIndex()
    {
        return Store_->StartingRowIndex_ + Store_->CommittedStoreRowCount_.load();
    }

    void AdjustUpperRowIndex()
    {
        UpperRowIndex_ = std::min(UpperRowIndex_, GetEndingRowIndex());
    }

    void PrepareBarrierFuture()
    {
        if (Timestamp_ == AsyncLastCommittedTimestamp) {
            // Don't wait for barrier in AsyncLastCommittedTimestamp mode.
            AdjustUpperRowIndex();
            return;
        }

        auto maxUpperRowIndex = GetEndingRowIndex();
        if (UpperRowIndex_ <= maxUpperRowIndex) {
            // Don't wait for barrier if enough rows are already visible.
            return;
        }

        auto barrierFuture = Store_->RuntimeData_->PreparedTransactionBarrier.GetBarrierFuture();
        if (auto optionalError = barrierFuture.TryGet(); optionalError && optionalError->IsOK()) {
            // Don't wait for barrier if the future is already set (e.g. no transaction is in prepared state).
            AdjustUpperRowIndex();
            return;
        }

        YT_TLOG_DEBUG("Will wait for prepared transactions to commit")
            .With("LowerRowIndex", LowerRowIndex_)
            .With("UpperRowIndex", UpperRowIndex_)
            .With("MaxUpperRowIndex", maxUpperRowIndex);

        auto tableProfiler = Store_->GetTablet()->GetTableProfiler();
        auto start = GetCpuInstant();

        auto waitOnBlockedRowTimer = GetWaitOnBlockedRowTimer(tableProfiler, InitialQueryKind_);

        BarrierFuture_ = barrierFuture
            .ToImmediatelyCancelable()
            .WithTimeout(Store_->Context_->GetTabletManagerConfig()->MaxBlockedRowWaitTime)
            .Apply(BIND([waitOnBlockedRowTimer, start] (const TError& error) {
                if (error.GetCode() == NYT::EErrorCode::Timeout) {
                    THROW_ERROR_EXCEPTION(NTabletClient::EErrorCode::BlockedRowWaitTimeout, "Timed out waiting on blocked row");
                }

                if (!error.IsOK()) {
                    THROW_ERROR error;
                }

                waitOnBlockedRowTimer.Record(CpuDurationToDuration(GetCpuInstant() - start));
            }));
    }

    TUnversionedRow CaptureRow(TOrderedDynamicRow dynamicRow, const TRowBufferPtr& rowBuffer)
    {
        if (!OptionalColumnFilter_) {
            // For flushes and snapshots only.
            auto columnCount = Store_->Schema_->GetColumnCount();
            if (static_cast<int>(dynamicRow.GetCount()) == columnCount) {
                // Fast path, dense row is same as sparse.
                return dynamicRow;
            }
            auto row = rowBuffer->AllocateUnversioned(columnCount);
            for (int index = 0; index < columnCount; ++index) {
                row[index] = MakeUnversionedSentinelValue(EValueType::Null, index);
            }
            for (const auto& srcValue : dynamicRow) {
                row[srcValue.Id] = srcValue;
            }
            return row;
        }

        auto columnCount = std::ssize(OptionalColumnFilter_->GetIndexes());
        auto row = rowBuffer->AllocateUnversioned(columnCount);
        for (int index = 0; index < columnCount; ++index) {
            ui16 id = static_cast<ui16>(OptionalColumnFilter_->GetIndexes()[index]);
            auto& dstValue = row[index];
            if (id == 0) {
                dstValue = MakeUnversionedInt64Value(TabletIndex_, id);
            } else if (id == 1) {
                dstValue = MakeUnversionedInt64Value(CurrentRowIndex_, id);
            } else if (const auto* srcValue = FindValueById(dynamicRow.Elements(), id - 2)) {
                dstValue = *srcValue;
                dstValue.Id = id;
            } else {
                dstValue = MakeUnversionedSentinelValue(EValueType::Null, id);
            }
        }
        return row;
    }
};

////////////////////////////////////////////////////////////////////////////////

namespace {

std::optional<int> GetTimestampColumnId(const TTableSchema& schema)
{
    const auto* column = schema.FindColumn(TimestampColumnName);
    if (!column) {
        return std::nullopt;
    }
    return schema.GetColumnIndex(*column);
}

std::optional<int> GetCumulativeDataWeightColumnId(const TTableSchema& schema)
{
    const auto* column = schema.FindColumn(CumulativeDataWeightColumnName);
    if (!column) {
        return std::nullopt;
    }
    return schema.GetColumnIndex(*column);
}

} // namespace

TOrderedDynamicStore::TOrderedDynamicStore(
    TStoreId id,
    TTablet* tablet,
    IStoreContextPtr context)
    : TDynamicStoreBase(id, tablet, std::move(context))
    , TimestampColumnId_(GetTimestampColumnId(*Schema_))
    , CumulativeDataWeightColumnId_(GetCumulativeDataWeightColumnId(*Schema_))
{
    AllocateCurrentSegment(InitialOrderedDynamicSegmentIndex);

    YT_TLOG_DEBUG("Ordered dynamic store created");
}

ISchemafulUnversionedReaderPtr TOrderedDynamicStore::CreateFlushReader()
{
    YT_VERIFY(FlushRowCount_ != -1);

    auto nodeMemoryUsageTracker = Tablet_->TryGetNodeMemoryUsageTracker();

    return DoCreateReader(
        -1,
        StartingRowIndex_,
        StartingRowIndex_ + FlushRowCount_,
        AsyncLastCommittedTimestamp,
        std::nullopt,
        EInitialQueryKind::TabletBackground,
        nodeMemoryUsageTracker
            ? nodeMemoryUsageTracker->WithCategory(EMemoryCategory::TabletBackground)
            : nullptr);
}

ISchemafulUnversionedReaderPtr TOrderedDynamicStore::CreateSnapshotReader()
{
    auto nodeMemoryUsageTracker = Tablet_->TryGetNodeMemoryUsageTracker();

    return DoCreateReader(
        -1,
        StartingRowIndex_,
        StartingRowIndex_ + GetRowCount(),
        AsyncLastCommittedTimestamp,
        std::nullopt,
        EInitialQueryKind::TabletBackground,
        nodeMemoryUsageTracker
            ? nodeMemoryUsageTracker->WithCategory(EMemoryCategory::TabletBackground)
            : nullptr);
}

void TOrderedDynamicStore::WriteRow(
    TUnversionedRow row,
    TWriteContext* context)
{
    YT_ASSERT(context->Phase == EWritePhase::Commit);

    bool hasTimestampColumn = false;
    bool hasCumulativeDataWeightColumn = false;
    int sparseRowSize = 0;
    for (const auto& srcValue : row) {
        if (srcValue.Type != EValueType::Null) {
            ++sparseRowSize;
            if (srcValue.Id == TimestampColumnId_) {
                hasTimestampColumn = true;
            }
            if (srcValue.Id == CumulativeDataWeightColumnId_) {
                hasCumulativeDataWeightColumn = true;
            }
        }
    }

    sparseRowSize += (!hasTimestampColumn && TimestampColumnId_) ? 1 : 0;
    sparseRowSize += (!hasCumulativeDataWeightColumn && CumulativeDataWeightColumnId_) ? 1 : 0;

    auto dynamicRow = RowBuffer_->AllocateUnversioned(sparseRowSize);
    int index = 0;
    for (const auto& srcValue : row) {
        if (srcValue.Type != EValueType::Null) {
            dynamicRow[index++] = RowBuffer_->CaptureValue(srcValue);
        }
    }

    if (TimestampColumnId_ && !hasTimestampColumn) {
        dynamicRow[index++] = MakeUnversionedUint64Value(context->CommitTimestamp.Underlying(), *TimestampColumnId_);
    }
    if (CumulativeDataWeightColumnId_ && !hasCumulativeDataWeightColumn) {
        dynamicRow[index++] = MakeUnversionedInt64Value(0, *CumulativeDataWeightColumnId_);
    }

    std::sort(
        dynamicRow.begin(),
        dynamicRow.end(),
        [] (const TUnversionedValue& lhs, const TUnversionedValue& rhs) {
            return lhs.Id < rhs.Id;
        });

    i64 dataWeight;
    // COMPAT(akozhikhov)
    if (auto context = TryGetCurrentMutationContext();
        context && static_cast<ETabletReign>(context->Request().Reign) < ETabletReign::NewHunkDataWeightComputation)
    {
        dataWeight = static_cast<i64>(NTableClient::GetDataWeight(dynamicRow));
    } else {
        dataWeight = NTableClient::GetDataWeightAfterHunkDecoding(dynamicRow, Schema_);
    }

    // NB: Includes the weight of the $timestamp column if it exists.
    // NB: Be sure to place writes of all additional columns before this line.
    if (CumulativeDataWeightColumnId_) {
        auto* cumulativeDataWeightValue = FindValueById(dynamicRow.Elements(), *CumulativeDataWeightColumnId_);
        YT_ASSERT(cumulativeDataWeightValue);

        GetTablet()->IncreaseCumulativeDataWeight(dataWeight);
        *cumulativeDataWeightValue = MakeUnversionedInt64Value(
            GetTablet()->GetCumulativeDataWeight(),
            *CumulativeDataWeightColumnId_);
    }

    CommitRow(dynamicRow);
    UpdateTimestampRange(context->CommitTimestamp);
    OnDynamicMemoryUsageUpdated();

    PerformanceCounters_->DynamicRowWrite.Counter.fetch_add(1, std::memory_order::relaxed);
    PerformanceCounters_->DynamicRowWriteDataWeight.Counter.fetch_add(dataWeight, std::memory_order::relaxed);
    ++context->RowCount;
    context->DataWeight += dataWeight;
}

void TOrderedDynamicStore::LockHunkStores(const THunkChunksInfo& hunkChunksInfo)
{
    const auto& hunkLockManager = Tablet_->GetHunkLockManager();
    for (const auto& [hunkStoreId, hunkStoreRef] : hunkChunksInfo.HunkChunkRefs) {
        YT_TLOG_DEBUG("Referencing hunk store during write row")
            .With("HunkStoreId", hunkStoreId)
            .With("RefCount", hunkStoreRef.HunkCount);
        YT_VERIFY(hunkLockManager->GetPersistentLockCount(hunkStoreId) > 0);
        auto [it, inserted] = HunkStoreRefs_.emplace(hunkStoreId, hunkStoreRef);
        if (!inserted) {
            hunkLockManager->IncrementPersistentLockCount(hunkStoreId, -1);

            // Should still be locked by us.
            YT_VERIFY(hunkLockManager->GetPersistentLockCount(hunkStoreId) > 0);

            auto& totalHunkStoreRef = it->second;
            totalHunkStoreRef.HunkCount += hunkStoreRef.HunkCount;
            totalHunkStoreRef.TotalHunkLength += hunkStoreRef.TotalHunkLength;
            YT_VERIFY(totalHunkStoreRef.ErasureCodec == hunkStoreRef.ErasureCodec);
        }
    }
}

std::vector<NTableClient::THunkChunkRef> TOrderedDynamicStore::GetHunkStoreRefs() const
{
    std::vector<NTableClient::THunkChunkRef> refs;
    refs.reserve(HunkStoreRefs_.size());
    for (const auto& [_, hunkStoreRef] : HunkStoreRefs_) {
        refs.push_back(hunkStoreRef);
    }
    return refs;
}

TOrderedDynamicRow TOrderedDynamicStore::GetRow(i64 rowIndex)
{
    rowIndex -= StartingRowIndex_;
    YT_ASSERT(rowIndex >= 0 && rowIndex < StoreRowCount_);
    int segmentIndex;
    i64 segmentRowIndex;
    if (rowIndex < (1LL << InitialOrderedDynamicSegmentIndex)) {
        segmentIndex = InitialOrderedDynamicSegmentIndex;
        segmentRowIndex = rowIndex;
    } else {
        segmentIndex = 64 - __builtin_clzl(rowIndex);
        segmentRowIndex = rowIndex - (1ULL << (segmentIndex - 1));
    }
    return TOrderedDynamicRow((*Segments_[segmentIndex])[segmentRowIndex]);
}

std::vector<TOrderedDynamicRow> TOrderedDynamicStore::GetAllRows()
{
    std::vector<TOrderedDynamicRow> rows;
    for (i64 index = StartingRowIndex_; index < StartingRowIndex_ + StoreRowCount_; ++index) {
        rows.push_back(GetRow(index));
    }
    return rows;
}

EStoreType TOrderedDynamicStore::GetType() const
{
    return EStoreType::OrderedDynamic;
}

i64 TOrderedDynamicStore::GetRowCount() const
{
    return StoreRowCount_;
}

void TOrderedDynamicStore::UpdateCommittedRowCount()
{
    CommittedStoreRowCount_.store(StoreRowCount_.load());
}

void TOrderedDynamicStore::Save(TSaveContext& context) const
{
    TStoreBase::Save(context);
    TOrderedStoreBase::Save(context);

    using NYT::Save;
    Save(context, HunkStoreRefs_);
}

void TOrderedDynamicStore::Load(TLoadContext& context)
{
    TStoreBase::Load(context);
    TOrderedStoreBase::Load(context);

    using NYT::Load;
    Load(context, HunkStoreRefs_);
}

void TOrderedDynamicStore::PopulateAddStoreDescriptor(NProto::TAddStoreDescriptor* descriptor)
{
    TDynamicStoreBase::PopulateAddStoreDescriptor(descriptor);

    descriptor->set_starting_row_index(GetStartingRowIndex());
}

TCallback<void(TSaveContext&)> TOrderedDynamicStore::AsyncSave()
{
    using NYT::Save;

    auto tableReader = CreateSnapshotReader();

    auto nodeMemoryUsageTracker = Tablet_->TryGetNodeMemoryUsageTracker();

    return BIND([=, this, this_ = MakeStrong(this)] (TSaveContext& context) {
        YT_TLOG_DEBUG("Store snapshot serialization started");

        auto chunkWriter = New<TMemoryWriter>();

        auto tableWriterConfig = New<TChunkWriterConfig>();
        tableWriterConfig->WorkloadDescriptor = TWorkloadDescriptor(EWorkloadCategory::SystemTabletRecovery);
        // Ensure deterministic snapshots.
        tableWriterConfig->SampleRate = 0.0;

        auto tableWriterOptions = New<TChunkWriterOptions>();
        tableWriterOptions->OptimizeFor = EOptimizeFor::Scan;
        // Ensure deterministic snapshots.
        tableWriterOptions->SetChunkCreationTime = false;
        if (nodeMemoryUsageTracker) {
            tableWriterOptions->MemoryUsageTracker = nodeMemoryUsageTracker
                ->WithCategory(EMemoryCategory::TabletBackground);
        }
        tableWriterOptions->Postprocess();

        auto tableWriter = CreateSchemalessChunkWriter(
            tableWriterConfig,
            tableWriterOptions,
            Schema_,
            /*nameTable*/ nullptr,
            chunkWriter,
            /*writeBlocksOptions*/ {},
            /*dataSink*/ std::nullopt);

        YT_TLOG_DEBUG("Serializing store snapshot");

        i64 rowCount = 0;
        while (auto batch = tableReader->Read()) {
            if (batch->IsEmpty()) {
                YT_TLOG_DEBUG("Waiting for table reader");
                WaitFor(tableReader->GetReadyEvent())
                    .ThrowOnError();
                continue;
            }

            auto rows = batch->MaterializeRows();
            rowCount += rows.size();
            if (!tableWriter->Write(rows)) {
                YT_TLOG_DEBUG("Waiting for table writer");
                WaitFor(tableWriter->GetReadyEvent())
                    .ThrowOnError();
            }
        }

        // psushin@ forbids empty chunks.
        if (rowCount == 0) {
            Save(context, false);
            return;
        }

        Save(context, true);

        // NB: This also closes chunkWriter.
        YT_TLOG_DEBUG("Closing table writer");
        WaitFor(tableWriter->Close())
            .ThrowOnError();

        Save(context, *chunkWriter->GetChunkMeta());

        auto blocks = TBlock::Unwrap(chunkWriter->GetBlocks());
        YT_TLOG_DEBUG("Writing store blocks")
            .With("RowCount", rowCount)
            .With("BlockCount", blocks.size());

        Save(context, blocks);

        YT_TLOG_DEBUG("Store snapshot serialization complete");
    });
}

void TOrderedDynamicStore::AsyncLoad(TLoadContext& context)
{
    using NYT::Load;

    if (Load<bool>(context)) {
        auto chunkMeta = New<TRefCountedChunkMeta>(Load<TChunkMeta>(context));
        auto blocks = Load<std::vector<TSharedRef>>(context);

        auto chunkState = New<TChunkState>(TChunkState{
            .BlockCache = GetNullBlockCache(),
            .TableSchema = Schema_,
        });

        auto chunkReader = CreateMemoryReader(
            chunkMeta,
            TBlock::Wrap(blocks));
        auto tableReader = CreateSchemafulChunkReader(
            Context_->GetColumnEvaluatorCache(),
            std::move(chunkState),
            New<TColumnarChunkMeta>(*chunkMeta),
            TChunkReaderConfig::GetDefault(),
            chunkReader,
            TClientChunkReadOptions(),
            Schema_,
            TSortColumns(),
            TReadRange());

        while (auto batch = tableReader->Read()) {
            if (batch->IsEmpty()) {
                WaitFor(tableReader->GetReadyEvent())
                    .ThrowOnError();
                continue;
            }

            for (auto row : batch->MaterializeRows()) {
                LoadRow(row);
            }
        }
    }

    // Cf. YT-4534
    if (StoreState_ == EStoreState::PassiveDynamic ||
        StoreState_ == EStoreState::RemovePrepared)
    {
        // NB: No more changes are possible after load.
        YT_VERIFY(FlushRowCount_ == -1);
        FlushRowCount_ = GetRowCount();
    }

    OnDynamicMemoryUsageUpdated();

    UpdateCommittedRowCount();
}

TOrderedDynamicStorePtr TOrderedDynamicStore::AsOrderedDynamic()
{
    return this;
}

i64 TOrderedDynamicStore::GetTimestampCount() const
{
    return GetRowCount();
}

i64 TOrderedDynamicStore::ClampMaxDynamicStoreTimestampCount(TMaxDynamicStoreTimestampCount configLimit) const
{
    return configLimit.Underlying();
}

ISchemafulUnversionedReaderPtr TOrderedDynamicStore::CreateReader(
    const TTabletSnapshotPtr& /*tabletSnapshot*/,
    int tabletIndex,
    i64 lowerRowIndex,
    i64 upperRowIndex,
    TTimestamp timestamp,
    const TColumnFilter& columnFilter,
    const NChunkClient::TClientChunkReadOptions& chunkReadOptions,
    std::optional<EWorkloadCategory> /*workloadCategory*/)
{
    return CreateSchemafulPerformanceCountingReader(
        DoCreateReader(
            tabletIndex,
            lowerRowIndex,
            upperRowIndex,
            timestamp,
            columnFilter,
            chunkReadOptions.InitialQueryKind,
            chunkReadOptions.MemoryUsageTracker),
        PerformanceCounters_,
        NTableClient::EDataSource::DynamicStore,
        chunkReadOptions.InitialQueryKind);
}

void TOrderedDynamicStore::OnSetPassive()
{
    YT_VERIFY(FlushRowCount_ == -1);
    FlushRowCount_ = GetRowCount();
}

void TOrderedDynamicStore::OnSetRemoved()
{
    YT_VERIFY(HasHydraContext());

    const auto& hunkLockManager = Tablet_->GetHunkLockManager();
    for (const auto& [hunkStoreId, hunkStoreRef] : HunkStoreRefs_) {
        hunkLockManager->IncrementPersistentLockCount(hunkStoreId, -1);

        YT_TLOG_DEBUG("Unreferencing hunk store before death")
            .With("HunkStoreId", hunkStoreId)
            .With("PersistentLockCount", hunkLockManager->GetPersistentLockCount(hunkStoreId))
            .With("TotalLockCount", hunkLockManager->GetTotalLockCount(hunkStoreId));
    }

    HunkStoreRefs_.clear();
}

void TOrderedDynamicStore::AllocateCurrentSegment(int index)
{
    CurrentSegmentIndex_ = index;
    CurrentSegmentCapacity_ = 1LL << (index - (index == InitialOrderedDynamicSegmentIndex ? 0 : 1));
    CurrentSegmentSize_ = 0;
    Segments_[CurrentSegmentIndex_] = std::make_unique<TOrderedDynamicRowSegment>(CurrentSegmentCapacity_);
}

void TOrderedDynamicStore::OnDynamicMemoryUsageUpdated()
{
    SetDynamicMemoryUsage(GetUncompressedDataSize());
}

void TOrderedDynamicStore::CommitRow(TOrderedDynamicRow row)
{
    if (CurrentSegmentSize_ == CurrentSegmentCapacity_) {
        AllocateCurrentSegment(CurrentSegmentIndex_ + 1);
    }
    (*Segments_[CurrentSegmentIndex_])[CurrentSegmentSize_] = row.GetHeader();
    ++CurrentSegmentSize_;
    StoreRowCount_ += 1;
    StoreValueCount_ += row.GetCount();
}

void TOrderedDynamicStore::LoadRow(TUnversionedRow row)
{
    std::vector<TUnversionedValue> values;
    values.reserve(row.GetCount());
    for (const auto& srcValue : row) {
        if (srcValue.Type != EValueType::Null) {
            values.push_back(srcValue);
        }
    }
    std::sort(
        values.begin(),
        values.end(),
        [] (const TUnversionedValue& lhs, const TUnversionedValue& rhs) {
            return lhs.Id < rhs.Id;
        });

    auto dynamicRow = RowBuffer_->AllocateUnversioned(values.size());
    for (int index = 0; index < std::ssize(values); ++index) {
        dynamicRow[index] = RowBuffer_->CaptureValue(values[index]);
    }
    CommitRow(dynamicRow);
}

ISchemafulUnversionedReaderPtr TOrderedDynamicStore::DoCreateReader(
    int tabletIndex,
    i64 lowerRowIndex,
    i64 upperRowIndex,
    TTimestamp timestamp,
    const std::optional<TColumnFilter>& optionalColumnFilter,
    EInitialQueryKind initialQueryKind,
    IMemoryUsageTrackerPtr memoryUsageTracker)
{
    return New<TReader>(
        this,
        tabletIndex,
        lowerRowIndex,
        upperRowIndex,
        timestamp,
        optionalColumnFilter,
        initialQueryKind,
        std::move(memoryUsageTracker));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
