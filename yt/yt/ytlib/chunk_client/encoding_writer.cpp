#include "encoding_writer.h"
#include "private.h"
#include "block_cache.h"
#include "config.h"

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/core/compression/codec.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/misc/serialize.h>
#include <yt/yt/core/misc/checksum.h>
#include <yt/yt/core/misc/memory_usage_tracker.h>

#include <yt/yt/core/rpc/dispatcher.h>

#include <yt/yt/core/profiling/timing.h>

namespace NYT::NChunkClient {

using namespace NConcurrency;
using namespace NProfiling;

////////////////////////////////////////////////////////////////////////////////

TEncodingWriter::TEncodingWriter(
    TEncodingWriterConfigPtr config,
    TEncodingWriterOptionsPtr options,
    IChunkWriterPtr chunkWriter,
    IChunkWriter::TWriteBlocksOptions writeBlocksOptions,
    IBlockCachePtr blockCache,
    NLogging::TLogger logger,
    IInvokerPtr compressionInvokerOverride)
    : Config_(std::move(config))
    , Options_(std::move(options))
    , ChunkWriter_(std::move(chunkWriter))
    , WriteBlocksOptions_(std::move(writeBlocksOptions))
    , BlockCache_(std::move(blockCache))
    , Logger(std::move(logger))
    , SizeSemaphore_(New<TAsyncSemaphore>(Config_->EncodeWindowSize))
    , CodecSemaphore_(New<TAsyncSemaphore>(Config_->CompressionConcurrency))
    , Codec_(NCompression::GetCodec(Options_->CompressionCodec))
    , CompressionInvoker_(compressionInvokerOverride
        ? std::move(compressionInvokerOverride)
        : CreateFixedPriorityInvoker(
            NRpc::TDispatcher::Get()->GetPrioritizedCompressionPoolInvoker(),
            Config_->WorkloadDescriptor.GetPriority()))
    , WritePendingBlockCallback_(BIND(
        &TEncodingWriter::WritePendingBlock,
        MakeWeak(this)).Via(CompressionInvoker_))
    , CompressionRatio_(Config_->DefaultCompressionRatio)
    , CodecTime_({Options_->CompressionCodec, TDuration::Zero()})
{ }

void TEncodingWriter::WriteBlock(
    TSharedRef block,
    EBlockType blockType,
    std::optional<int> groupIndex)
{
    block = TrackMemory(Options_->MemoryUsageTracker, std::move(block));

    EnsureOpen();

    UncompressedSize_ += block.Size();
    SizeSemaphore_->Acquire(block.Size());

    auto blockFuture = CodecSemaphore_->AsyncAcquire().AsUnique().Apply(
        BIND(
            ThrowOnDestroyed(&TEncodingWriter::DoCompressBlock),
            MakeWeak(this),
            std::move(block),
            blockType,
            AddedBlockIndex_,
            groupIndex)
        .AsyncVia(CompressionInvoker_));
    PendingBlocks_.Enqueue(blockFuture);

    YT_TLOG_DEBUG("Pending block added")
        .With("Block", AddedBlockIndex_);

    ++AddedBlockIndex_;
}

void TEncodingWriter::WriteBlock(
    std::vector<TSharedRef> vectorizedBlock,
    EBlockType blockType,
    std::optional<int> groupIndex)
{
    i64 uncompressedBlockSize = GetByteSize(vectorizedBlock);
    // NB(sabdenovch): may overaccount memory if some parts of the vectorized block were tracked in the past.
    // Overaccounting is not expected to persist for long, compression is cheap, while memory tracking
    // hits internal spinlocks way too often.
    auto memoryGuard = TMemoryUsageTrackerGuard::Acquire(Options_->MemoryUsageTracker, uncompressedBlockSize);

    EnsureOpen();

    SizeSemaphore_->Acquire(uncompressedBlockSize);
    UncompressedSize_ += uncompressedBlockSize;

    auto blockFuture = CodecSemaphore_->AsyncAcquire().AsUnique().Apply(
        BIND(
            &TEncodingWriter::DoCompressVector,
            MakeStrong(this),
            std::move(vectorizedBlock),
            blockType,
            AddedBlockIndex_,
            groupIndex,
            std::move(memoryGuard))
        .AsyncVia(CompressionInvoker_));
    PendingBlocks_.Enqueue(blockFuture);

    YT_TLOG_DEBUG("Pending block added")
        .With("Block", AddedBlockIndex_);

    ++AddedBlockIndex_;
}

void TEncodingWriter::EnsureOpen()
{
    if (!OpenFuture_) {
        OpenFuture_ = ChunkWriter_->Open();
        OpenFuture_.Subscribe(BIND([this, this_ = MakeStrong(this)] (const TError& error) {
            if (!error.IsOK()) {
                CompletionError_.TrySet(error);
            } else {
                YT_TLOG_DEBUG("Underlying session for encoding writer opened")
                    .With("ChunkId", ChunkWriter_->GetChunkId());
                PendingBlocks_.Dequeue().Subscribe(
                    WritePendingBlockCallback_);
            }
        }));
    }
}

void TEncodingWriter::CacheUncompressedBlock(
    const TSharedRef& block,
    EBlockType blockType,
    int blockIndex)
{
    // We cannot cache blocks before chunk writer is open, since we do not know the #ChunkId.
    auto blockId = TBlockId(ChunkWriter_->GetChunkId(), blockIndex);
    BlockCache_->PutBlock(blockId, blockType, TBlock(block));
}

TBlock TEncodingWriter::DoCompressBlock(
    const TSharedRef& uncompressedBlock,
    EBlockType blockType,
    int blockIndex,
    std::optional<int> groupIndex,
    TAsyncSemaphoreGuard&&)
{
    YT_TLOG_DEBUG("Started compressing block")
        .With("Block", blockIndex)
        .With("Codec", Codec_->GetId())
        .With("UncompressedBlockSize", uncompressedBlock.Size());

    TBlock compressedBlock;
    compressedBlock.GroupIndex = groupIndex;
    {
        TFiberWallTimer timer;
        auto finally = Finally([&] {
            auto guard = WriterGuard(CodecTimeLock_);
            CodecTime_.CpuDuration += timer.GetElapsedTime();
        });
        compressedBlock.Data = Codec_->Compress(uncompressedBlock);
    }

    compressedBlock.Data = TrackMemory(Options_->MemoryUsageTracker, std::move(compressedBlock.Data));

    if (Config_->ComputeChecksum) {
        compressedBlock.Checksum = GetChecksum(compressedBlock.Data);
    }

    if (Config_->VerifyCompression) {
        VerifyBlock(uncompressedBlock, compressedBlock.Data);
    }

    YT_TLOG_DEBUG("Finished compressing block")
        .With("Block", blockIndex)
        .With("Codec", Codec_->GetId())
        .With("UncompressedBlockSize", uncompressedBlock.Size())
        .With("CompressedBlockSize", compressedBlock.Size());

    if (Any(BlockCache_->GetSupportedBlockTypes() & blockType)) {
        YT_UNUSED_FUTURE(OpenFuture_.Apply(BIND(
            &TEncodingWriter::CacheUncompressedBlock,
            MakeWeak(this),
            uncompressedBlock,
            blockType,
            blockIndex)));
    }

    auto sizeToRelease = -static_cast<i64>(compressedBlock.Size()) + uncompressedBlock.Size();
    ProcessCompressedBlock(sizeToRelease);

    return compressedBlock;
}

TBlock TEncodingWriter::DoCompressVector(
    const std::vector<TSharedRef>& uncompressedVectorizedBlock,
    EBlockType blockType,
    int blockIndex,
    std::optional<int> groupIndex,
    const TMemoryUsageTrackerGuard& /*memoryGuardHolder*/,
    TAsyncSemaphoreGuard&&)
{
    i64 uncompressedBlockSize = GetByteSize(uncompressedVectorizedBlock);

    YT_TLOG_DEBUG("Started compressing vectorized block")
        .With("Block", blockIndex)
        .With("Codec", Codec_->GetId())
        .With("UncompressedBlockSize", uncompressedBlockSize);

    TBlock compressedBlock;
    compressedBlock.GroupIndex = groupIndex;
    {
        TFiberWallTimer timer;
        auto finally = Finally([&] {
            auto guard = WriterGuard(CodecTimeLock_);
            CodecTime_.CpuDuration += timer.GetElapsedTime();
        });
        compressedBlock.Data = Codec_->Compress(uncompressedVectorizedBlock);
    }

    compressedBlock.Data = TrackMemory(Options_->MemoryUsageTracker, std::move(compressedBlock.Data));

    if (Config_->ComputeChecksum) {
        compressedBlock.Checksum = GetChecksum(compressedBlock.Data);
    }

    if (Config_->VerifyCompression) {
        VerifyVector(uncompressedVectorizedBlock, compressedBlock.Data);
    }

    YT_TLOG_DEBUG("Finished compressing vectorized block")
        .With("Block", blockIndex)
        .With("Codec", Codec_->GetId())
        .With("UncompressedBlockSize", GetByteSize(uncompressedVectorizedBlock))
        .With("CompressedBlockSize", compressedBlock.Size());

    if (Any(BlockCache_->GetSupportedBlockTypes() & blockType)) {
        struct TMergedTag { };
        // Handle none codec separately to avoid merging block parts twice.
        auto uncompressedBlock = Options_->CompressionCodec == NCompression::ECodec::None
            ? compressedBlock.Data
            : MergeRefsToRef<TMergedTag>(uncompressedVectorizedBlock);
        YT_UNUSED_FUTURE(OpenFuture_.Apply(BIND(
            &TEncodingWriter::CacheUncompressedBlock,
            MakeWeak(this),
            uncompressedBlock,
            blockType,
            blockIndex)));
    }

    auto sizeToRelease = -compressedBlock.Size() + uncompressedBlockSize;
    ProcessCompressedBlock(sizeToRelease);

    return compressedBlock;
}

void TEncodingWriter::VerifyVector(
    const std::vector<TSharedRef>& uncompressedVectorizedBlock,
    const TSharedRef& compressedBlock)
{
    try {
        auto decompressedBlock = Codec_->Decompress(compressedBlock);

        YT_TLOG_FATAL_IF(
            decompressedBlock.Size() != GetByteSize(uncompressedVectorizedBlock),
            "Compression verification failed: decompressed size mismatch")
            .With("Expected", GetByteSize(uncompressedVectorizedBlock))
            .With("Actual", decompressedBlock.Size());

        const char* current = decompressedBlock.Begin();
        for (size_t blockIndex = 0; blockIndex < uncompressedVectorizedBlock.size(); ++blockIndex) {
            const auto& block = uncompressedVectorizedBlock[blockIndex];

            i64 differBitsCount = 0;
            i64 firstMismatchedBitPosition = -1;

            const unsigned char* expected = reinterpret_cast<const unsigned char*>(block.Begin());
            const unsigned char* actual = reinterpret_cast<const unsigned char*>(current);

            for (size_t i = 0; i < block.Size(); ++i) {
                unsigned char diff = expected[i] ^ actual[i];
                if (diff != 0) {
                    differBitsCount += std::popcount(diff);

                    if (firstMismatchedBitPosition == -1) {
                        firstMismatchedBitPosition = i * CHAR_BIT + std::countr_zero(diff);
                    }
                }
            }

            YT_TLOG_FATAL_IF(differBitsCount > 0, "Compression verification failed: content differs")
                .With("BlockIndex", blockIndex)
                .With("BlockSize", block.Size())
                .With("DifferBitsCount", differBitsCount)
                .With("FirstMismatchedBitPosition", firstMismatchedBitPosition)
                .With("FirstMismatchedByteExpected", expected[firstMismatchedBitPosition / CHAR_BIT])
                .With("FirstMismatchedByteActual", actual[firstMismatchedBitPosition / CHAR_BIT]);

            current += block.Size();
        }
    } catch (const std::exception& ex) {
        YT_TLOG_FATAL("Compression verification failed: decompressor error")
            .With(ex);
    }
}

void TEncodingWriter::VerifyBlock(
    const TSharedRef& uncompressedBlock,
    const TSharedRef& compressedBlock)
{
    try {
        auto decompressedBlock = Codec_->Decompress(compressedBlock);

        YT_TLOG_FATAL_IF(
            !TRef::AreBitwiseEqual(decompressedBlock, uncompressedBlock),
            "Compression verification failed: content differs");
    } catch (const std::exception& ex) {
        YT_TLOG_FATAL("Compression verification failed: decompressor error")
            .With(ex);
    }
}

void TEncodingWriter::ProcessCompressedBlock(i64 sizeToRelease)
{
    if (sizeToRelease > 0) {
        SizeSemaphore_->Release(sizeToRelease);
    } else {
        SizeSemaphore_->Acquire(-sizeToRelease);
    }
}

void TEncodingWriter::WritePendingBlock(const TErrorOr<TBlock>& blockOrError)
{
    YT_VERIFY(blockOrError.IsOK());

    const auto& block = blockOrError.Value();
    if (!block) {
        // Sentinel element.
        CompletionError_.Set(TError());
        return;
    }

    // NB(psushin): We delay updating compressed size until passing it to underlying invoker,
    // in order not to look suspicious when writing data is much slower than compression, but not completely stalled;
    // otherwise merge jobs on loaded cluster may seem suspicious.
    CompressedSize_ += block.Size();
    CompressionRatio_ = double(CompressedSize_) / UncompressedSize_;

    YT_TLOG_DEBUG("Writing pending block")
        .With("Block", WrittenBlockIndex_);

    auto isReady = ChunkWriter_->WriteBlock(WriteBlocksOptions_, Config_->WorkloadDescriptor, block);
    ++WrittenBlockIndex_;

    auto finally = Finally([&] {
        SizeSemaphore_->Release(block.Size());
    });

    if (!isReady) {
        auto error = WaitFor(ChunkWriter_->GetReadyEvent());
        if (!error.IsOK()) {
            CompletionError_.Set(error);
            return;
        }
    }

    PendingBlocks_.Dequeue().Subscribe(
        WritePendingBlockCallback_);
}

bool TEncodingWriter::IsReady() const
{
    return SizeSemaphore_->IsReady() && !CompletionError_.IsSet();
}

TFuture<void> TEncodingWriter::GetReadyEvent()
{
    return AnySet(std::vector{
        CompletionError_.ToFuture().ToUncancelable(),
        SizeSemaphore_->GetReadyEvent().ToUncancelable()});
}

TFuture<void> TEncodingWriter::Flush()
{
    YT_TLOG_DEBUG("Flushing encoding writer");

    // This must be the last enqueued element.
    PendingBlocks_.Enqueue(TBlock());
    return CompletionError_.ToFuture();
}

i64 TEncodingWriter::GetUncompressedSize() const
{
    return UncompressedSize_;
}

i64 TEncodingWriter::GetCompressedSize() const
{
    // NB: #CompressedSize_ may have not been updated yet (updated in compression invoker).
    return static_cast<i64>(GetUncompressedSize() * GetCompressionRatio());
}

double TEncodingWriter::GetCompressionRatio() const
{
    return CompressionRatio_.load();
}

TCodecDuration TEncodingWriter::GetCompressionDuration() const
{
    auto guard = ReaderGuard(CodecTimeLock_);
    return CodecTime_;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkClient
