#include "compression_dictionary_builder.h"

#include "bootstrap.h"
#include "config.h"
#include "hunk_chunk.h"
#include "private.h"
#include "slot_manager.h"
#include "sorted_chunk_store.h"
#include "store.h"
#include "tablet.h"
#include "tablet_manager.h"
#include "tablet_slot.h"
#include "tablet_snapshot_store.h"

#include <yt/yt/server/node/tablet_node/helpers.h>

#include <yt/yt/server/lib/tablet_node/config.h>

#include <yt/yt/server/lib/tablet_server/proto/tablet_manager.pb.h>

#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/transaction.h>

#include <yt/yt/ytlib/chunk_client/block_cache.h>
#include <yt/yt/ytlib/chunk_client/chunk_replica_cache.h>
#include <yt/yt/ytlib/chunk_client/confirming_writer.h>
#include <yt/yt/ytlib/chunk_client/deferred_chunk_meta.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/ytlib/table_client/cached_versioned_chunk_meta.h>

#include <yt/yt/ytlib/transaction_client/action.h>

#include <yt/yt/client/hydra/public.h>

#include <yt/yt/client/table_client/helpers.h>

#include <yt/yt/core/compression/dictionary_codec.h>

#include <yt/yt/core/concurrency/thread_pool.h>

#include <util/random/shuffle.h>

namespace NYT::NTabletNode {

using namespace NApi;
using namespace NChunkClient;
using namespace NCompression;
using namespace NConcurrency;
using namespace NHydra;
using namespace NLogging;
using namespace NObjectClient;
using namespace NProfiling;
using namespace NTableChunkFormat;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTracing;
using namespace NYTree;
using namespace NTransactionClient;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = TabletNodeLogger;

////////////////////////////////////////////////////////////////////////////////

struct TDictionaryCompressionSampleTag
{ };

struct TDictionaryCompressionTag
{ };

static constexpr int MinSampledBlockCountPerChunk = 3;

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TBuildCompressionDictionarySession)

class TBuildCompressionDictionarySession
    : public TRefCounted
{
public:
    TBuildCompressionDictionarySession(
        IBootstrap* bootstrap,
        IInvokerPtr dictionaryBuilderInvoker,
        ITabletSlotPtr slot,
        const TTablet* tablet,
        EDictionaryCompressionPolicy policy,
        std::vector<TStoreId> storeIds,
        std::vector<i64> storeWeights,
        TAsyncSemaphoreGuard semaphoreGuard)
        : Bootstrap_(bootstrap)
        , Config_(tablet->GetSettings().MountConfig->ValueDictionaryCompression)
        , DictionaryBuilderInvoker_(std::move(dictionaryBuilderInvoker))
        , Slot_(std::move(slot))
        , TabletId_(tablet->GetId())
        , MountRevision_(tablet->GetMountRevision())
        , Policy_(policy)
        , StoreIds_(std::move(storeIds))
        , StoreWeights_(std::move(storeWeights))
        , SemaphoreGuard_(std::move(semaphoreGuard))
        , Logger(TabletNodeLogger()
            .WithTag("Policy", Policy_)
            .WithTag("CellId", Slot_->GetCellId())
            .WithTags(tablet->GetLoggingTags()))
    {
        YT_VERIFY(!StoreIds_.empty());
        YT_VERIFY(StoreIds_.size() == StoreWeights_.size());
    }

    void Run()
    {
        auto readerProfiler = New<TReaderProfiler>();
        auto writerProfiler = New<TWriterProfiler>();

        TClientChunkReadOptions chunkReadOptions{
            .WorkloadDescriptor = TWorkloadDescriptor(WorkloadCategory_),
            .ReadSessionId = TReadSessionId::Create(),
            .MemoryUsageTracker = Bootstrap_->GetNodeMemoryUsageTracker()->WithCategory(
                EMemoryCategory::TabletBackground),
        };

        Logger.AddTag("ReadSessionId", chunkReadOptions.ReadSessionId);

        auto traceContext = TTraceContext::NewRoot("CompressionDictionaryBuilder");
        TTraceContextGuard traceContextGuard(traceContext);

        const auto& tabletManager = Slot_->GetTabletManager();
        auto* tablet = tabletManager->FindTablet(TabletId_);
        if (!tablet) {
            YT_TLOG_DEBUG("Tablet is missing, aborting dictionary building");
            return;
        }

        const auto& snapshotStore = Bootstrap_->GetTabletSnapshotStore();
        auto tabletSnapshot = snapshotStore->FindTabletSnapshot(TabletId_, MountRevision_);
        if (!tabletSnapshot) {
            YT_TLOG_DEBUG("Tablet snapshot is missing, aborting dictionary building");
            OnSessionFailed(tablet, /*backoff*/ false);
            return;
        }

        PackBaggageFromTabletSnapshot(traceContext, ETabletIOCategory::DictionaryBuilding, tabletSnapshot);

        std::vector<TSortedChunkStorePtr> stores;
        stores.reserve(StoreIds_.size());
        for (const auto& storeId : StoreIds_) {
            auto store = tablet->FindStore(storeId);
            if (!store) {
                YT_TLOG_DEBUG("Store is missing, aborting dictionary building")
                    .With("StoreId", storeId);
                OnSessionFailed(tablet, /*backoff*/ false);
                return;
            }

            auto typedStore = store->AsSortedChunk();
            YT_VERIFY(typedStore);
            stores.push_back(std::move(typedStore));
        }

        chunkReadOptions.HunkChunkReaderStatistics = CreateHunkChunkReaderStatistics(
            tabletSnapshot->Settings.MountConfig->EnableHunkColumnarProfiling,
            tabletSnapshot->PhysicalSchema);

        bool failed = false;
        try {
            NProfiling::TWallTimer timer;

            YT_TLOG_DEBUG("Compression dictionary building started");

            auto transaction = StartTransaction(tabletSnapshot->TablePath);

            tablet->ThrottleTabletStoresUpdate(Slot_, Logger);

            WaitFor(BIND(
                &TBuildCompressionDictionarySession::DoRun,
                MakeStrong(this),
                tabletSnapshot,
                stores,
                chunkReadOptions,
                transaction->GetId(),
                readerProfiler)
                .AsyncVia(DictionaryBuilderInvoker_)
                .Run())
                .ThrowOnError();

            SemaphoreGuard_.Release();

            YT_VERIFY(HunkWriter_);
            if (HunkWriter_->HasHunks()) {
                NTabletServer::NProto::TReqUpdateTabletStores actionRequest;
                ToProto(actionRequest.mutable_tablet_id(), TabletId_);
                actionRequest.set_mount_revision(ToProto(tablet->GetMountRevision()));
                actionRequest.set_create_hunk_chunks_during_prepare(true);
                actionRequest.set_update_reason(ToProto(ETabletStoresUpdateReason::DictionaryBuilding));

                auto* descriptor = actionRequest.add_hunk_chunks_to_add();
                ToProto(descriptor->mutable_chunk_id(), HunkWriter_->GetChunkId());
                *descriptor->mutable_chunk_meta() = *HunkWriter_->GetMeta();
                FilterProtoExtensions(
                    descriptor->mutable_chunk_meta()->mutable_extensions(),
                    GetMasterChunkMetaExtensionTagsFilter());

                auto actionData = MakeTransactionActionData(actionRequest);
                auto masterCellId = Bootstrap_->GetCellId(CellTagFromId(TabletId_));

                transaction->AddAction(masterCellId, actionData);
                transaction->AddAction(Slot_->GetCellId(), actionData);
            } else {
                THROW_ERROR_EXCEPTION("Could not train any actual compression dictionary");
            }

            const auto& tabletManager = Slot_->GetTabletManager();
            WaitFor(tabletManager->CommitTabletStoresUpdateTransaction(tablet, transaction))
                .ThrowOnError();

            OnSessionSucceeded(tablet);

            tabletSnapshot->TabletRuntimeData->Errors
                .BackgroundErrors[ETabletBackgroundActivity::DictionaryBuilding].Store(TError());

            YT_TLOG_DEBUG("Compression dictionary building completed")
                .With("WallTime", timer.GetElapsedTime())
                .With("DictionaryTrainingTime", DictionaryTrainingTimer_.GetElapsedTime())
                .With("AddedHunkChunkId", (HunkWriter_->HasHunks() ? HunkWriter_->GetChunkId() : NullChunkId));
        } catch (const std::exception& ex) {
            failed = true;

            static constexpr auto Message = "Compression dictionary building failed"_sb;
            auto error = TError(Message)
                .With("tablet_id", TabletId_)
                .With("background_activity", ETabletBackgroundActivity::DictionaryBuilding)
                .With(ex);
            tabletSnapshot->TabletRuntimeData->Errors
                .BackgroundErrors[ETabletBackgroundActivity::DictionaryBuilding].Store(error);

            OnSessionFailed(tablet, /*backoff*/ true);

            YT_TLOG_ERROR(Message)
                .With("BackgroundActivity", ETabletBackgroundActivity::DictionaryBuilding)
                .With(ex);
        }

        readerProfiler->Update(
            /*reader*/ nullptr,
            chunkReadOptions.ChunkReaderStatistics,
            chunkReadOptions.HunkChunkReaderStatistics);
        writerProfiler->Update(
            HunkWriter_,
            /*hunkChunkWriterStatistics*/ nullptr);

        readerProfiler->Profile(tabletSnapshot, EChunkReadProfilingMethod::DictionaryBuilding, failed);
        writerProfiler->Profile(tabletSnapshot, EChunkWriteProfilingMethod::DictionaryBuilding, failed);
    }

private:
    struct TSamplerInfo
    {
        struct TColumnInfo
        {
            const NTableClient::TColumnStableName StableName;

            std::vector<TSharedRef> Samples;
            int ProcessedNonNullSampleCount = 0;
            int ProcessedSampleCount = 0;

            i64 SampledDataWeight = 0;
            i64 ProcessedDataWeight = 0;

            TSharedRef Dictionary;
        };

        THashMap<int, TColumnInfo> ColumnIdToInfo;

        int ProcessedChunkCount = 0;
        i64 FetchedBlocksSize = 0;
    };

    struct TSampledBlock
    {
        int BlockIndex;
        int PreviousBlockIndex;
        i64 BlockRowCount;
        i64 UncompressedSize;

        TSampledBlock(const NTableClient::NProto::TDataBlockMeta& blockMeta, int index, int previousIndex)
            : BlockIndex(index)
            , PreviousBlockIndex(previousIndex)
            , BlockRowCount(blockMeta.row_count())
            , UncompressedSize(blockMeta.uncompressed_size())
        { }

        TSampledBlock(const NColumnarChunkFormat::TPreparedChunkMeta::TGroupInfo& group, int index, i64 uncompressedSize)
            : BlockIndex(group.BlockIds[index])
            , PreviousBlockIndex(index == 0 ? -1 : group.BlockIds[index - 1])
            , BlockRowCount(group.BlockChunkRowCounts[index] - (index == 0 ? 0 : group.BlockChunkRowCounts[index - 1]))
            , UncompressedSize(uncompressedSize)
        { }

        bool operator<(const TSampledBlock& other) const
        {
            return BlockIndex < other.BlockIndex;
        }
    };

    struct TSamplingRead
    {
        std::vector<TSampledBlock> Blocks;
        TColumnFilter::TIndexes ColumnIds;
    };

    IBootstrap* const Bootstrap_;
    const TDictionaryCompressionConfigPtr Config_;
    const IInvokerPtr DictionaryBuilderInvoker_;
    // TODO(akozhikhov): New workload category?
    const EWorkloadCategory WorkloadCategory_ = EWorkloadCategory::SystemTabletCompaction;
    const ITabletSlotPtr Slot_;
    const TTabletId TabletId_;
    const TRevision MountRevision_;

    const EDictionaryCompressionPolicy Policy_;
    const std::vector<TStoreId> StoreIds_;
    std::vector<i64> StoreWeights_;

    TAsyncSemaphoreGuard SemaphoreGuard_;

    IVersionedReaderPtr Reader_;
    IHunkChunkPayloadWriterPtr HunkWriter_;

    TSamplerInfo SamplerInfo_;
    TWallTimer DictionaryTrainingTimer_;

    TLogger Logger;


    NNative::ITransactionPtr StartTransaction(const TYPath& tablePath)
    {
        auto transactionAttributes = CreateEphemeralAttributes();
        transactionAttributes->Set("title", Format("Compression dictionary building: table %v, tablet %v",
            tablePath,
            TabletId_));

        TTransactionStartOptions transactionOptions;
        transactionOptions.AutoAbort = false;
        transactionOptions.Attributes = std::move(transactionAttributes);
        transactionOptions.CoordinatorMasterCellTag = CellTagFromId(TabletId_);
        transactionOptions.ReplicateToMasterCellTags = TCellTagList();
        transactionOptions.StartCypressTransaction = false;

        auto transaction = WaitFor(Bootstrap_->GetClient()->StartNativeTransaction(
            NTransactionClient::ETransactionType::Master,
            transactionOptions))
            .ValueOrThrow();

        Logger.AddTag("TransactionId", transaction->GetId());

        YT_TLOG_DEBUG("Compression dictionary building transaction created")
            .With("TransactionId", transaction->GetId());

        return transaction;
    }

    void DoRun(
        const TTabletSnapshotPtr& tabletSnapshot,
        const std::vector<TSortedChunkStorePtr>& stores,
        const TClientChunkReadOptions& chunkReadOptions,
        TTransactionId transactionId,
        TReaderProfilerPtr readerProfiler)
    {
        YT_VERIFY(stores.size() == StoreWeights_.size());

        const auto& schema = tabletSnapshot->PhysicalSchema;
        for (int index = schema->GetKeyColumnCount(); index < schema->GetColumnCount(); ++index) {
            if (schema->Columns()[index].MaxInlineHunkSize()) {
                EmplaceOrCrash(
                    SamplerInfo_.ColumnIdToInfo,
                    index,
                    TSamplerInfo::TColumnInfo{
                        .StableName = schema->Columns()[index].StableName(),
                    });
            }
        }

        YT_VERIFY(StoreWeights_[0] > 0);
        for (int index = 1; index < std::ssize(StoreWeights_); ++index) {
            YT_VERIFY(StoreWeights_[index] > 0);
            StoreWeights_[index] += StoreWeights_[index - 1];
        }

        while (ShouldSampleMore()) {
            FetchSamplesFromChunk(tabletSnapshot, stores, chunkReadOptions, readerProfiler);
            ++SamplerInfo_.ProcessedChunkCount;
        }

        ProduceCompressionDictionariesForColumns();
        WriteCompressionDictionary(tabletSnapshot, transactionId);
    }

    TSamplingRead BuildLookupSamplingRead(
        const TCachedVersionedChunkMetaPtr& chunkMeta,
        TColumnFilter::TIndexes columnIds)
    {
        TSamplingRead read;
        read.ColumnIds = std::move(columnIds);

        int blockCount = chunkMeta->DataBlockMeta()->data_blocks_size();
        read.Blocks.reserve(blockCount);
        for (int index = 0; index < blockCount; ++index) {
            read.Blocks.emplace_back(chunkMeta->DataBlockMeta()->data_blocks(index), index, index - 1);
        }

        return read;
    }

    std::vector<TSamplingRead> BuildVersionedColumnarSamplingReads(
        const TCachedVersionedChunkMetaPtr& chunkMeta,
        const TColumnFilter::TIndexes& columnIds)
    {
        auto preparedMeta = chunkMeta->GetPreparedChunkMeta();
        THashMap<ui16, TSamplingRead> groupToRead;

        for (int id : columnIds) {
            int columnIndex = FindChunkColumnIndex(chunkMeta->ChunkSchema(), id);
            if (columnIndex == -1) {
                continue;
            }

            ui16 groupId = preparedMeta->ColumnInfos[columnIndex].GroupId;
            auto [it, inserted] = groupToRead.try_emplace(groupId);
            auto& read = it->second;
            read.ColumnIds.push_back(id);

            if (inserted) {
                const auto& group = preparedMeta->GroupInfos[groupId];
                int blockCount = std::ssize(group.BlockIds);
                read.Blocks.reserve(blockCount);
                for (int index = 0; index < blockCount; ++index) {
                    read.Blocks.emplace_back(group, index, preparedMeta->BlockUncompressedSizes[group.BlockIds[index]]);
                }
            }
        }

        std::vector<TSamplingRead> reads;
        reads.reserve(groupToRead.size());
        for (auto& [_, read] : groupToRead) {
            reads.push_back(std::move(read));
        }

        return reads;
    }

    std::vector<TSamplingRead> BuildUnversionedColumnarSamplingReads(
        const TCachedVersionedChunkMetaPtr& chunkMeta,
        const TColumnFilter::TIndexes& columnIds)
    {
        THashMap<int, TSamplingRead> firstBlockIdToRead;

        for (int id : columnIds) {
            int columnIndex = FindChunkColumnIndex(chunkMeta->ChunkSchema(), id);
            if (columnIndex == -1) {
                continue;
            }

            const auto& segments = chunkMeta->ColumnMeta()->columns(columnIndex).segments();
            if (segments.empty()) {
                continue;
            }

            const int firstBlockIndex = segments.Get(0).block_index();
            auto [it, inserted] = firstBlockIdToRead.try_emplace(firstBlockIndex);
            auto& read = it->second;
            read.ColumnIds.push_back(id);

            if (inserted) {
                int lastBlockIndex = -1;
                for (const auto& segment : segments) {
                    const int blockIndex = segment.block_index();
                    if (blockIndex != lastBlockIndex) {
                        read.Blocks.emplace_back(
                            chunkMeta->DataBlockMeta()->data_blocks(blockIndex),
                            blockIndex,
                            lastBlockIndex);
                        lastBlockIndex = blockIndex;
                    }
                }
            }
        }

        std::vector<TSamplingRead> reads;
        reads.reserve(firstBlockIdToRead.size());
        for (auto& [_, read] : firstBlockIdToRead) {
            reads.push_back(std::move(read));
        }

        return reads;
    }

    void FetchSamplesFromChunk(
        const TTabletSnapshotPtr& tabletSnapshot,
        const std::vector<TSortedChunkStorePtr>& stores,
        const TClientChunkReadOptions& chunkReadOptions,
        const TReaderProfilerPtr& readerProfiler)
    {
        TColumnFilter::TIndexes unsaturatedColumnIds;
        for (const auto& [columnId, columnInfo] : SamplerInfo_.ColumnIdToInfo) {
            if (!IsColumnSaturated(columnInfo)) {
                unsaturatedColumnIds.push_back(columnId);
            }
        }

        i64 randomNumber = RandomNumber<ui64>(StoreWeights_.back());
        auto storeIndex = std::distance(
            StoreWeights_.begin(),
            std::upper_bound(StoreWeights_.begin(), StoreWeights_.end(), randomNumber));

        const auto& store = stores[storeIndex];
        YT_VERIFY(store->GetId() == StoreIds_[storeIndex]);

        auto backendReader = store->GetBackendReaders(WorkloadCategory_);
        auto chunkMeta = WaitFor(store->GetCachedVersionedChunkMeta(
            backendReader.ChunkReader,
            chunkReadOptions,
            /*prepareColumnarMeta*/ true,
            /*compressBlockLastKeys*/ false))
            .ValueOrThrow();
        auto chunkFormat = chunkMeta->GetChunkFormat();

        YT_TLOG_DEBUG("Compression dictionary builder will fetch samples")
            .With("IterationCount", SamplerInfo_.ProcessedChunkCount)
            .WithFormat("StoreIndex", "%v/%v", storeIndex, StoreIds_.size())
            .With("StoreId", StoreIds_[storeIndex])
            .With("ChunkFormat", chunkFormat);

        // This is just some very rough approximation.
        auto desiredPerChunkSampleCount = std::max(Config_->DesiredSampleCount / Config_->DesiredProcessedChunkCount, 1);

        std::vector<TSamplingRead> samplingReads;

        // NB: As of now we cannot read from unversioned chunks with specified column filter.
        bool produceAllVersions = true;
        switch (chunkFormat) {
            case EChunkFormat::TableUnversionedSchemalessHorizontal:
                produceAllVersions = false;
                [[fallthrough]];
            case EChunkFormat::TableVersionedSimple:
            case EChunkFormat::TableVersionedSlim:
            case EChunkFormat::TableVersionedIndexed:
                samplingReads.push_back(BuildLookupSamplingRead(chunkMeta, std::move(unsaturatedColumnIds)));
                break;

            case EChunkFormat::TableVersionedColumnar:
                samplingReads = BuildVersionedColumnarSamplingReads(chunkMeta, unsaturatedColumnIds);
                break;

            case EChunkFormat::TableUnversionedColumnar:
                produceAllVersions = false;
                samplingReads = BuildUnversionedColumnarSamplingReads(chunkMeta, unsaturatedColumnIds);
                break;

            default:
                THROW_ERROR_EXCEPTION("Unsupported chunk format %Qlv",
                    chunkFormat);
        }

        // NB: Cache-based readers do not support filtering in versioned reads as well, except for new columnar reader.
        if (store->GetInMemoryMode() != EInMemoryMode::None && chunkFormat != EChunkFormat::TableVersionedColumnar) {
            produceAllVersions = false;
        }

        auto transformBound = [&] (int blockIndex) {
            auto owningRow = TUnversionedOwningRow(chunkMeta->BlockLastKeys()[blockIndex]);

            return WidenKeySuccessor(
                owningRow,
                tabletSnapshot->PhysicalSchema->GetKeyColumnCount());
        };

        THashSet<TChunkId> referencedHunkChunkIds;
        for (const auto& hunkRef : store->HunkChunkRefs()) {
            EmplaceOrCrash(referencedHunkChunkIds, hunkRef.HunkChunk->GetId());
        }

        for (auto& read : samplingReads) {
            auto& blocks = read.Blocks;
            Shuffle(blocks.begin(), blocks.end());

            i64 currentSampleCount = 0;
            std::vector<TSampledBlock> pickedBlocks;

            while (!blocks.empty()) {
                pickedBlocks.push_back(blocks.back());
                blocks.pop_back();

                const auto& pickedBlock = pickedBlocks.back();

                currentSampleCount += pickedBlock.BlockRowCount;
                SamplerInfo_.FetchedBlocksSize += pickedBlock.UncompressedSize;

                if (currentSampleCount >= desiredPerChunkSampleCount &&
                    std::ssize(pickedBlocks) >= MinSampledBlockCountPerChunk)
                {
                    break;
                }
            }

            Sort(pickedBlocks);

            std::vector<TUnversionedOwningRow> owningBounds;
            owningBounds.reserve(pickedBlocks.size() * 2);
            std::vector<TRowRange> readRanges;
            readRanges.reserve(pickedBlocks.size());

            for (const auto& block : pickedBlocks) {
                auto blockUpperBound = transformBound(block.BlockIndex);
                auto blockLowerBound = block.PreviousBlockIndex == -1 ? MinKey() : transformBound(block.PreviousBlockIndex);
                owningBounds.push_back(blockLowerBound);
                owningBounds.push_back(blockUpperBound);
                readRanges.emplace_back(blockLowerBound, blockUpperBound);
            }

            auto sharedReadRanges = MakeSharedRange(std::move(readRanges), std::move(owningBounds));

            TColumnFilter columnFilter(std::move(read.ColumnIds));

            auto readSamples = [&] (TSharedRange<TRowRange> ranges) {
                // TODO(akozhikhov): Prevent block cache pollution when reading here.
                auto reader = CreateHunkInliningVersionedReader(
                    tabletSnapshot->Settings.HunkReaderConfig,
                    store->CreateReader(
                        tabletSnapshot,
                        std::move(ranges),
                        AsyncLastCommittedTimestamp,
                        produceAllVersions,
                        columnFilter,
                        chunkReadOptions,
                        WorkloadCategory_),
                    tabletSnapshot->ChunkFragmentReader,
                    tabletSnapshot->DictionaryCompressionFactory,
                    tabletSnapshot->PhysicalSchema,
                    referencedHunkChunkIds,
                    chunkReadOptions,
                    tabletSnapshot->PerformanceCounters);

                WaitForFast(reader->Open())
                    .ThrowOnError();

                auto count = ProcessRows(reader);

                readerProfiler->Update(
                    reader,
                    /*chunkReaderStatistics*/ nullptr,
                    /*hunkChunkReaderStatistics*/ nullptr);

                return count;
            };

            i64 processedRowCount = 0;
            if (chunkFormat == EChunkFormat::TableUnversionedColumnar) {
                // TODO(smalltownboy): Fix unversioned columnar reader merging reading ranges in YT-23184.
                for (int index = 0; index < std::ssize(sharedReadRanges); ++index) {
                    processedRowCount += readSamples(sharedReadRanges.Slice(index, index + 1));
                }
            } else {
                processedRowCount = readSamples(sharedReadRanges);
            }

            YT_TLOG_ERROR_IF(currentSampleCount != processedRowCount, "Compression dictionary builder processed unexpected number of rows")
                .With("Actual", processedRowCount)
                .With("Expected", currentSampleCount)
                .With("ChunkId", store->GetId())
                .WithFormat("Ranges", "[%v]", MakeFormattableView(
                    sharedReadRanges,
                    [&] (auto* builder, const auto& readRange) {
                        builder->AppendFormat("(%v : %v);",
                            readRange.first,
                            readRange.second);
                    }));
        }
    }

    int ProcessRows(const IVersionedReaderPtr& reader)
    {
        int processedRowCount = 0;
        TRowBatchReadOptions readOptions;
        while (auto batch = reader->Read(readOptions)) {
            if (batch->IsEmpty()) {
                WaitForFast(reader->GetReadyEvent())
                    .ThrowOnError();
                continue;
            }

            for (auto row : batch->MaterializeRows()) {
                ++processedRowCount;

                for (const auto& value : row.Values()) {
                    // FIXME(akozhikhov): Now we ignore column filter when reading all versions from backing store.
                    // auto& columnInfo = GetOrCrash(SamplerInfo_.ColumnIdToInfo, value.Id);
                    auto it = SamplerInfo_.ColumnIdToInfo.find(value.Id);
                    if (it == SamplerInfo_.ColumnIdToInfo.end()) {
                        continue;
                    }
                    auto& columnInfo = it->second;
                    ++columnInfo.ProcessedSampleCount;

                    if (value.Type == EValueType::Null) {
                        continue;
                    }

                    YT_VERIFY(IsStringLikeType(value.Type));
                    YT_VERIFY(None(value.Flags & EValueFlags::Hunk));

                    // YT-21327.
                    if (value.Length == 0) {
                        continue;
                    }

                    MaybeAddSample(
                        &columnInfo,
                        TRef(value.Data.String, value.Length));
                };
            }
        }

        return processedRowCount;
    }

    void MaybeAddSample(TSamplerInfo::TColumnInfo* columnInfo, TRef sample)
    {
        ++columnInfo->ProcessedNonNullSampleCount;
        columnInfo->ProcessedDataWeight += sample.Size();

        bool canAddSample = false;
        if (IsColumnSaturated(*columnInfo)) {
            // NB: This is some variation of reservoir sampling where we have additional constraint
            // over data weight which makes it a little chaotic.
            int indexInReservoir = RandomNumber<ui32>(columnInfo->ProcessedNonNullSampleCount);
            if (indexInReservoir < std::ssize(columnInfo->Samples)) {
                std::swap(columnInfo->Samples.back(), columnInfo->Samples[indexInReservoir]);
                auto newDataWeight = columnInfo->SampledDataWeight - std::ssize(columnInfo->Samples.back()) + std::ssize(sample);
                if (newDataWeight >= Config_->DesiredSampledDataWeight) {
                    columnInfo->SampledDataWeight -= columnInfo->Samples.back().Size();
                    columnInfo->Samples.pop_back();
                }
                canAddSample = true;
            }
        } else {
            canAddSample = true;
        }

        if (canAddSample) {
            columnInfo->Samples.push_back(TSharedRef::MakeCopy<TDictionaryCompressionSampleTag>(sample));
            columnInfo->SampledDataWeight += sample.Size();
        }
    }

    bool ShouldSampleMore() const
    {
        auto logUponFinishedSampling = [&] (TStringBuf reason) {
            YT_TLOG_DEBUG("Compression dictionary builder finished sampling rows")
                .With("Reason", reason)
                .With("ChunkCount", SamplerInfo_.ProcessedChunkCount)
                .With("FetchedBlocksSize", SamplerInfo_.FetchedBlocksSize)
                .WithFormat("ColumnStatistics", "{%v}", MakeFormattableView(
                    SamplerInfo_.ColumnIdToInfo,
                    [&] (auto* builder, const auto& columnInfo) {
                        builder->AppendFormat("%Qv: {", columnInfo.second.StableName);
                        builder->AppendFormat("Samples: %v/%v/%v, ",
                            columnInfo.second.Samples.size(),
                            columnInfo.second.ProcessedNonNullSampleCount,
                            columnInfo.second.ProcessedSampleCount);
                        builder->AppendFormat("DataWeight: %v/%v}",
                            columnInfo.second.SampledDataWeight,
                            columnInfo.second.ProcessedDataWeight);
                    }));
        };

        if (SamplerInfo_.FetchedBlocksSize > Config_->MaxFetchedBlocksSize) {
            logUponFinishedSampling("\"max_fetched_blocks_size\" exceeded");
            return false;
        }

        if (SamplerInfo_.ProcessedChunkCount > Config_->MaxProcessedChunkCount) {
            logUponFinishedSampling("\"max_processed_chunk_count\" exceeded");
            return false;
        }

        bool hasUnsaturatedColumn = false;
        for (const auto& [_, columnInfo] : SamplerInfo_.ColumnIdToInfo) {
            if (columnInfo.ProcessedSampleCount > Config_->MaxProcessedSampleCount) {
                logUponFinishedSampling("\"max_processed_sample_count\" exceeded");
                return false;
            }

            if (columnInfo.ProcessedDataWeight > Config_->MaxProcessedDataWeight) {
                logUponFinishedSampling("\"max_processed_data_weight\" exceeded");
                return false;
            }

            hasUnsaturatedColumn |= !IsColumnSaturated(columnInfo);
        }

        if (SamplerInfo_.ProcessedChunkCount < Config_->DesiredProcessedChunkCount) {
            return true;
        }

        if (!hasUnsaturatedColumn) {
            logUponFinishedSampling("all columns are saturated");
        }

        return hasUnsaturatedColumn;
    }

    bool IsColumnSaturated(const TSamplerInfo::TColumnInfo& columnInfo) const
    {
        return
            std::ssize(columnInfo.Samples) >= Config_->DesiredSampleCount &&
            columnInfo.SampledDataWeight >= Config_->DesiredSampledDataWeight;
    }

    void ProduceCompressionDictionariesForColumns()
    {
        DictionaryTrainingTimer_.Restart();
        for (auto& [columnId, columnInfo] : SamplerInfo_.ColumnIdToInfo) {
            i64 totalDataWeight = 0;
            for (const auto& sample : columnInfo.Samples) {
                totalDataWeight += sample.Size();
            }
            YT_VERIFY(columnInfo.SampledDataWeight == totalDataWeight);
            YT_VERIFY(columnInfo.SampledDataWeight <= columnInfo.ProcessedDataWeight);
            YT_VERIFY(std::ssize(columnInfo.Samples) <= columnInfo.ProcessedNonNullSampleCount);
            YT_VERIFY(columnInfo.ProcessedNonNullSampleCount <= columnInfo.ProcessedSampleCount);

            auto dictionaryOrError = GetDictionaryCompressionCodec()->TrainCompressionDictionary(
                Config_->ColumnDictionarySize,
                columnInfo.Samples);
            if (dictionaryOrError.IsOK()) {
                columnInfo.Dictionary = TrackMemory(
                    Bootstrap_->GetNodeMemoryUsageTracker()->WithCategory(EMemoryCategory::TabletBackground),
                    std::move(dictionaryOrError.Value()));
            } else {
                YT_TLOG_DEBUG("Compression dictionary training error occurred; builder will skip corresponding column")
                    .With("ColumnId", columnId)
                    .With(dictionaryOrError);
            }
            columnInfo.Samples.clear();
        }
        DictionaryTrainingTimer_.Stop();
    }

    void WriteCompressionDictionary(
        const TTabletSnapshotPtr& tabletSnapshot,
        TTransactionId transactionId)
    {
        auto hunkWriterConfig = CloneYsonStruct(tabletSnapshot->Settings.HunkWriterConfig);
        hunkWriterConfig->WorkloadDescriptor = TWorkloadDescriptor(WorkloadCategory_);
        hunkWriterConfig->MinUploadReplicationFactor = hunkWriterConfig->UploadReplicationFactor;

        auto hunkWriterOptions = CloneYsonStruct(tabletSnapshot->Settings.HunkWriterOptions);
        hunkWriterOptions->ValidateResourceUsageIncrease = false;
        hunkWriterOptions->ConsistentChunkReplicaPlacementHash = tabletSnapshot->ConsistentChunkReplicaPlacementHash;
        // NB: Disable erasure encoding for dictionary hunk chunks.
        hunkWriterOptions->ErasureCodec = NErasure::ECodec::None;

        auto chunkWriter = CreateConfirmingWriter(
            hunkWriterConfig,
            hunkWriterOptions,
            CellTagFromId(tabletSnapshot->TabletId),
            transactionId,
            tabletSnapshot->SchemaId,
            /*parentChunkListId*/ {},
            Bootstrap_->GetClient(),
            Bootstrap_->GetLocalHostName(),
            GetNullBlockCache(),
            /*trafficMeter*/ nullptr,
            Bootstrap_->GetOutThrottler(WorkloadCategory_));

        HunkWriter_ = CreateHunkChunkPayloadWriter(
            TWorkloadDescriptor(WorkloadCategory_),
            hunkWriterConfig,
            Bootstrap_->GetNodeMemoryUsageTracker()->WithCategory(EMemoryCategory::TabletBackground),
            chunkWriter,
            /*underlyingOptions*/ {});

        WaitFor(HunkWriter_->Open())
            .ThrowOnError();

        struct TColumnDictionaryAddress
        {
            int BlockIndex;
            i64 BlockOffset;
            i64 Length;
        };

        THashMap<int, TColumnDictionaryAddress> addresses;
        for (const auto& [columnId, columnInfo] : SamplerInfo_.ColumnIdToInfo) {
            if (!columnInfo.Dictionary) {
                continue;
            }

            // Check that creation of digested dictionary works properly.
            try {
                auto estimatedSize = GetDictionaryCompressionCodec()->EstimateDigestedCompressionDictionarySize(
                    std::ssize(columnInfo.Dictionary),
                    tabletSnapshot->Settings.HunkReaderConfig->CompressionLevel);
                auto storage = TSharedMutableRef::Allocate<TDictionaryCompressionTag>(estimatedSize, { .InitializeStorage = false });
                Y_UNUSED(GetDictionaryCompressionCodec()->ConstructDigestedCompressionDictionary(
                    columnInfo.Dictionary,
                    storage,
                    tabletSnapshot->Settings.HunkReaderConfig->CompressionLevel));

                estimatedSize = GetDictionaryCompressionCodec()->EstimateDigestedDecompressionDictionarySize(
                    std::ssize(columnInfo.Dictionary));
                storage = TSharedMutableRef::Allocate<TDictionaryCompressionTag>(estimatedSize, { .InitializeStorage = false });
                Y_UNUSED(GetDictionaryCompressionCodec()->ConstructDigestedDecompressionDictionary(
                    columnInfo.Dictionary,
                    storage));
            } catch (const std::exception& ex) {
                YT_TLOG_ALERT("Trained compression dictionary cannot be digested; skipping it")
                    .With("ColumnId", columnId)
                    .With("DictionarySize", columnInfo.Dictionary.Size())
                    .With(ex);
                continue;
            }

            auto [blockIndex, blockOffset, ready] = HunkWriter_->WriteHunk(
                columnInfo.Dictionary,
                columnInfo.Dictionary.size());
            EmplaceOrCrash(
                addresses,
                columnId,
                TColumnDictionaryAddress{
                    .BlockIndex = blockIndex,
                    .BlockOffset = blockOffset,
                    .Length = std::ssize(columnInfo.Dictionary),
                });
            if (!ready) {
                WaitFor(HunkWriter_->GetReadyEvent())
                    .ThrowOnError();
            }
        }

        // This is actually redundant.
        HunkWriter_->OnParentReaderFinished(/*compressionDictionaryId*/ NullChunkId);
        YT_VERIFY(HunkWriter_->GetErasureCodecId() == NErasure::ECodec::None);

        HunkWriter_->GetMeta()->RegisterFinalizer([&] (TDeferredChunkMeta* meta) mutable {
            auto miscExt = GetProtoExtension<NChunkClient::NProto::TMiscExt>(meta->extensions());
            miscExt.set_dictionary_compression_policy(ToProto(Policy_));
            SetProtoExtension(meta->mutable_extensions(), miscExt);

            NTableClient::NProto::TCompressionDictionaryExt compressionDictionaryExt;
            for (const auto& [columnId, columnInfo] : SamplerInfo_.ColumnIdToInfo) {
                auto addressIt = addresses.find(columnId);
                if (addressIt == addresses.end()) {
                    continue;
                }

                auto* protoColumnInfo = compressionDictionaryExt.add_column_infos();
                ToProto(protoColumnInfo->mutable_stable_name(), columnInfo.StableName);
                protoColumnInfo->set_length(addressIt->second.Length);
                protoColumnInfo->set_block_index(addressIt->second.BlockIndex);
                protoColumnInfo->set_block_offset(addressIt->second.BlockOffset);
            }
            SetProtoExtension(meta->mutable_extensions(), compressionDictionaryExt);
        });

        WaitFor(HunkWriter_->Close())
            .ThrowOnError();

        if (!HunkWriter_->HasHunks()) {
            return;
        }

        if (tabletSnapshot->Settings.MountConfig->RegisterChunkReplicasOnStoresUpdate) {
            const auto& chunkReplicaCache = Bootstrap_->GetConnection()->GetChunkReplicaCache();
            chunkReplicaCache->UpdateReplicas(chunkWriter->GetChunkId(), TAllyReplicasInfo::FromChunkWriter(chunkWriter));
        }

        YT_TLOG_DEBUG("Compression dictionary builder finished writing dictionary hunk chunk")
            .With("ChunkId", chunkWriter->GetChunkId())
            .With("DictionarySizes", MakeFormattableView(
                SamplerInfo_.ColumnIdToInfo,
                [&] (auto* builder, const auto& columnInfoIt) {
                    if (!columnInfoIt.second.Dictionary) {
                        builder->AppendString("<null>");
                    } else {
                        builder->AppendFormat("%v",
                            columnInfoIt.second.Dictionary.size());
                    }
                }));
    }

    void OnSessionSucceeded(TTablet* tablet) const
    {
        tablet->SetDictionaryBuildingInProgress(Policy_, false);
        tablet->SetCompressionDictionaryRebuildBackoffTime(Policy_, TInstant::Now() + Config_->RebuildPeriod);
    }

    void OnSessionFailed(TTablet* tablet, bool backoff) const
    {
        tablet->SetDictionaryBuildingInProgress(Policy_, false);
        if (backoff) {
            tablet->SetCompressionDictionaryRebuildBackoffTime(Policy_, TInstant::Now() + Config_->BackoffPeriod);
        }
    }

    int FindChunkColumnIndex(const TTableSchemaPtr& chunkSchema, int columnId) const
    {
        const auto& stableName = GetOrCrash(SamplerInfo_.ColumnIdToInfo, columnId).StableName;
        const auto* column = chunkSchema->FindColumnByStableName(stableName);
        if (!column) {
            return -1;
        }

        return chunkSchema->GetColumnIndex(*column);
    }
};

DEFINE_REFCOUNTED_TYPE(TBuildCompressionDictionarySession)

////////////////////////////////////////////////////////////////////////////////

class TCompressionDictionaryBuilder
    : public ICompressionDictionaryBuilder
{
public:
    TCompressionDictionaryBuilder(IBootstrap* bootstrap)
        : Bootstrap_(bootstrap)
        , Config_(Bootstrap_->GetTabletNodeConfig()->CompressionDictionaryBuilder)
        , ThreadPool_(CreateThreadPool(Config_->ThreadPoolSize, "ComprDctBldr"))
        , BuildTaskSemaphore_(New<TProfiledAsyncSemaphore>(
            Config_->MaxConcurrentBuildTasks,
            Profiler_.Gauge("/running_tasks")))
    { }

    void Start() override
    {
        const auto& slotManager = Bootstrap_->GetSlotManager();
        slotManager->SubscribeScanSlot(BIND(
            &TCompressionDictionaryBuilder::OnScanSlot,
            MakeWeak(this)));

        Bootstrap_->SubscribeTabletNodeConfigChanged(BIND(
            &TCompressionDictionaryBuilder::OnDynamicConfigChanged,
            MakeWeak(this)));
    }

private:
    struct TBuildCompressionDictionaryRequest
    {
        TTabletId TabletId;
        TInstant DictionaryRebuildBackoffTime;
        NTableClient::EDictionaryCompressionPolicy Policy;

        std::vector<TStoreId> StoreIds;
        std::vector<i64> StoreWeights;
    };

    IBootstrap* const Bootstrap_;
    const TCompressionDictionaryBuilderConfigPtr Config_;

    const TProfiler Profiler_ = TabletNodeProfiler().WithPrefix("/compression_dict_builder");
    const TCounter StartedTasksCounter_ = Profiler_.Counter("/started_tasks");

    // TODO(akozhikhov): Use Compression thread pool when it becomes fair share.
    const IThreadPoolPtr ThreadPool_;
    const TAsyncSemaphorePtr BuildTaskSemaphore_;


    void OnDynamicConfigChanged(
        const TTabletNodeDynamicConfigPtr& /*oldConfig*/,
        const TTabletNodeDynamicConfigPtr& newConfig)
    {
        const auto& dynamicConfig = newConfig->CompressionDictionaryBuilder;
        ThreadPool_->SetThreadCount(dynamicConfig->ThreadPoolSize.value_or(Config_->ThreadPoolSize));
        BuildTaskSemaphore_->SetTotal(dynamicConfig->MaxConcurrentBuildTasks.value_or(Config_->MaxConcurrentBuildTasks));
    }

    void OnScanSlot(const ITabletSlotPtr& slot)
    {
        if (slot->GetAutomatonState() != EPeerState::Leading) {
            return;
        }

        YT_TLOG_DEBUG("Compression dictionary builder started scanning slot")
            .With("CellId", slot->GetCellId());

        const auto& tabletManager = slot->GetTabletManager();
        std::vector<TBuildCompressionDictionaryRequest> requests;
        for (const auto& [_, tablet] : tabletManager->Tablets()) {
            auto tabletRequests = ScanTablet(tablet);
            requests.insert(
                requests.end(),
                std::make_move_iterator(tabletRequests.begin()),
                std::make_move_iterator(tabletRequests.end()));
        }

        YT_TLOG_DEBUG("Compression dictionary builder finished scanning slot")
            .With("CellId", slot->GetCellId());

        SortBy(requests, [] (const auto& request) {
            return request.DictionaryRebuildBackoffTime;
        });

        int requestIndex = 0;
        for (; requestIndex < std::ssize(requests); ++requestIndex) {
            if (!StartTask(slot, requests[requestIndex])) {
                break;
            }
        }

        YT_TLOG_DEBUG("Compression dictionary builder finished scheduling tasks")
            .With("CellId", slot->GetCellId())
            .With("FeasibleTaskCount", requests.size())
            .With("StartedTaskCount", requestIndex);
    }

    std::vector<TBuildCompressionDictionaryRequest> ScanTablet(TTablet* tablet)
    {
        if (tablet->GetState() != ETabletState::Mounted) {
            return {};
        }

        if (!tablet->IsPhysicallySorted() || tablet->IsReplicated()) {
            return {};
        }

        const auto& mountConfig = tablet->GetSettings().MountConfig;
        const auto& config = mountConfig->ValueDictionaryCompression;
        if (!config->Enable) {
            return {};
        }

        if (!tablet->SmoothMovementData().IsTabletStoresUpdateAllowed(/*isCommonFlush*/ false)) {
            return {};
        }

        const auto& schema = tablet->GetPhysicalSchema();
        bool hasHunkValueColumns = false;
        for (int index = schema->GetKeyColumnCount(); index < schema->GetColumnCount(); ++index) {
            hasHunkValueColumns |= schema->Columns()[index].MaxInlineHunkSize().has_value();
        }
        if (!hasHunkValueColumns) {
            return {};
        }

        std::vector<TBuildCompressionDictionaryRequest> requests;

        if (!tablet->IsDictionaryBuildingInProgress(EDictionaryCompressionPolicy::LargeChunkFirst) &&
            TInstant::Now() >= tablet->GetCompressionDictionaryRebuildBackoffTime(
                EDictionaryCompressionPolicy::LargeChunkFirst))
        {
            MaybeAddWeightBasedRequest(tablet, &requests);
        }

        if (!tablet->IsDictionaryBuildingInProgress(EDictionaryCompressionPolicy::FreshChunkFirst) &&
            TInstant::Now() >= tablet->GetCompressionDictionaryRebuildBackoffTime(
                EDictionaryCompressionPolicy::FreshChunkFirst))
        {
            MaybeAddFreshnessBasedRequest(tablet, &requests);
        }

        return requests;
    }

    void MaybeAddWeightBasedRequest(TTablet* tablet, std::vector<TBuildCompressionDictionaryRequest>* requests)
    {
        MaybeAddRequest(
            EDictionaryCompressionPolicy::LargeChunkFirst,
            tablet,
            requests,
            [] (const IChunkStorePtr& store) {
                return store->GetUncompressedDataSize();
            });
    }

    void MaybeAddFreshnessBasedRequest(TTablet* tablet, std::vector<TBuildCompressionDictionaryRequest>* requests)
    {
        std::optional<TInstant> oldestChunkCreationTime;
        auto findOldestChunk = [&] (const TPartition* partition) {
            for (const auto& store : partition->Stores()) {
                if (store->GetType() == EStoreType::SortedChunk) {
                    auto chunkStore = store->AsChunk();
                    oldestChunkCreationTime = oldestChunkCreationTime
                        ? std::min(*oldestChunkCreationTime, chunkStore->GetCreationTime())
                        : chunkStore->GetCreationTime();
                }
            }
        };

        findOldestChunk(tablet->GetEden());
        for (const auto& partition : tablet->PartitionList()) {
            findOldestChunk(partition.get());
        }

        MaybeAddRequest(
            EDictionaryCompressionPolicy::FreshChunkFirst,
            tablet,
            requests,
            [&] (const IChunkStorePtr& store) {
                auto minutes = (store->GetCreationTime() - *oldestChunkCreationTime).Minutes();
                return static_cast<i64>(std::log(minutes + 3));
            });
    }

    template <typename TComputeWeight>
    void MaybeAddRequest(
        EDictionaryCompressionPolicy policy,
        TTablet* tablet,
        std::vector<TBuildCompressionDictionaryRequest>* requests,
        const TComputeWeight& computeWeight)
    {
        const auto& mountConfig = tablet->GetSettings().MountConfig;
        const auto& config = mountConfig->ValueDictionaryCompression;
        if (!config->AppliedPolicies.contains(policy)) {
            return;
        }

        auto& request = requests->emplace_back();
        request.TabletId = tablet->GetId();
        request.DictionaryRebuildBackoffTime = tablet->GetCompressionDictionaryRebuildBackoffTime(policy);
        request.Policy = policy;

        auto addStoresToRequest = [&] (const TPartition* partition) {
            for (const auto& store : partition->Stores()) {
                if (store->GetType() == EStoreType::SortedChunk && TypeFromId(store->GetId()) != EObjectType::ChunkView) {
                    auto chunkStore = store->AsChunk();
                    request.StoreIds.push_back(chunkStore->GetId());
                    request.StoreWeights.push_back(computeWeight(chunkStore));
                }
            }
        };

        addStoresToRequest(tablet->GetEden());
        for (const auto& partition : tablet->PartitionList()) {
            addStoresToRequest(partition.get());
        }

        if (request.StoreIds.empty()) {
            requests->pop_back();
            return;
        }

        YT_TLOG_DEBUG_IF(mountConfig->EnableLsmVerboseLogging, "Added compression dictionary build request")
            .With(tablet->GetLoggingTags())
            .With("Policy", policy)
            .With("StoreCount", request.StoreIds.size());
    }

    bool StartTask(
        const ITabletSlotPtr& slot,
        const TBuildCompressionDictionaryRequest& request)
    {
        auto semaphoreGuard = TAsyncSemaphoreGuard::TryAcquire(BuildTaskSemaphore_);
        if (!semaphoreGuard) {
            return false;
        }

        auto* tablet = slot->GetTabletManager()->GetTablet(request.TabletId);

        YT_VERIFY(!tablet->IsDictionaryBuildingInProgress(request.Policy));
        tablet->SetDictionaryBuildingInProgress(request.Policy, true);

        auto session = New<TBuildCompressionDictionarySession>(
            Bootstrap_,
            ThreadPool_->GetInvoker(),
            slot,
            tablet,
            request.Policy,
            request.StoreIds,
            request.StoreWeights,
            std::move(semaphoreGuard));

        tablet->GetEpochAutomatonInvoker()->Invoke(BIND(
            &TBuildCompressionDictionarySession::Run,
            session));

        YT_TLOG_DEBUG("Compression dictionary builder started new task")
            .With(tablet->GetLoggingTags())
            .With("Policy", request.Policy)
            .With("DictionaryRebuildBackoffTime", request.DictionaryRebuildBackoffTime)
            .With("StoreCount", request.StoreIds.size());

        StartedTasksCounter_.Increment();

        return true;
    }
};

////////////////////////////////////////////////////////////////////////////////

ICompressionDictionaryBuilderPtr CreateCompressionDictionaryBuilder(IBootstrap* bootstrap)
{
    return New<TCompressionDictionaryBuilder>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
