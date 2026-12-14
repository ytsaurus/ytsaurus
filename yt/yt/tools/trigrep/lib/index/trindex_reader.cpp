#include "trindex_reader.h"

#include "helpers.h"
#include "posting_codec.h"

#include <yt/yt/tools/trigrep/lib/io/read_throttler.h>

#include <yt/yt/core/compression/zstd.h>

#include <yt/yt/core/misc/error.h>

#include <library/cpp/yt/coding/bit_io.h>
#include <library/cpp/yt/coding/interpolative.h>
#include <library/cpp/yt/coding/varint.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <util/system/unaligned_mem.h>

#include <algorithm>
#include <bit>
#include <limits>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

namespace {

struct TTrindexSegmentTag
{ };

constexpr i64 SyncTagSize = NCompression::NDetail::ZstdSyncTagSize;
constexpr i64 TrigramByteSize = 3;
constexpr i64 BitReaderSlackSize = sizeof(ui64);

constexpr ui8 MaxShortBitpackedTag = 47;
constexpr ui8 MaxLongBitpackedTag = 55;
constexpr ui8 BitmapGroupTag = 60;
constexpr ui8 GroupSize1Tag = 61;
constexpr ui8 GroupSize2Tag = 62;
constexpr ui8 TerminatorGroupTag = 63;
constexpr int GroupTagBitCount = 6;
constexpr ui8 GroupTagMask = (1U << GroupTagBitCount) - 1;
constexpr i64 BitmapByteSize = 32;

[[noreturn]] void ThrowTruncated()
{
    THROW_ERROR_EXCEPTION("Log index is truncated");
}

[[noreturn]] void ThrowNotCovering()
{
    THROW_ERROR_EXCEPTION("Log index does not cover the log");
}

[[noreturn]] void ThrowInconsistentChunk(int chunkIndex)
{
    THROW_ERROR_EXCEPTION("Log index chunk %v is inconsistent", chunkIndex);
}

[[noreturn]] void ThrowBrokenSegment()
{
    THROW_ERROR_EXCEPTION("Log index segment is broken");
}

void ValidateBytesAvailable(const char* src, const char* end, i64 size)
{
    if (end - src < size) {
        ThrowBrokenSegment();
    }
}

bool HasValidCounts(const TChunkIndexHeader& header)
{
    return
        header.InputSize >= 0 &&
        header.SegmentsSize >= 0 &&
        header.IndexedTrigramCount >= 0 &&
        header.LineCount >= 0 &&
        header.FrameCount > 0 &&
        header.BlockCount >= 0 &&
        header.SegmentCount >= 0 &&
        header.IndexedTrigramCount <= header.TrigramCount &&
        static_cast<ui64>(header.BlockCount) <= MaxBlocksPerChunk &&
        static_cast<ui64>(header.TrigramCount) <= TotalTrigramCount &&
        (header.BlockCount > 0 || header.IndexedTrigramCount == 0);
}

template <class T>
std::vector<T> ParseTable(TNonNullPtr<const char*> current, int count)
{
    std::vector<T> table(count);
    auto size = static_cast<i64>(count) * static_cast<i64>(sizeof(T));
    std::copy(*current, *current + size, reinterpret_cast<char*>(table.data()));
    *current += size;
    return table;
}

const char* SkipLongGroup(const char* src, const char* end, int bitWidth)
{
    ui32 mask = (1U << bitWidth) - 1;
    int bitOffset = 0;
    for (;;) {
        ValidateBytesAvailable(src, end, 2);
        ui32 value = (ReadUnaligned<ui16>(src) >> bitOffset) & mask;
        bitOffset += bitWidth;
        if (bitOffset >= 8) {
            bitOffset -= 8;
            ++src;
        }
        if (value == 0) {
            return src + (bitOffset != 0);
        }
    }
}

const char* SkipList(const char* src, const char* end)
{
    while (src < end) {
        auto low = static_cast<ui8>(*src++);
        if (low == TerminatorGroupTag) {
            return src;
        }
        ValidateBytesAvailable(src, end, 1);
        ++src;
        auto tag = static_cast<ui8>(low & GroupTagMask);
        i64 payloadSize = 0;
        if (tag == GroupSize1Tag) {
            payloadSize = 1;
        } else if (tag == GroupSize2Tag) {
            payloadSize = 2;
        } else if (tag == BitmapGroupTag) {
            payloadSize = BitmapByteSize;
        } else if (tag <= MaxShortBitpackedTag) {
            int bitWidth = (tag & 7) + 1;
            int groupSize = (tag >> 3) + 3;
            payloadSize = 1 + ((groupSize - 1) * bitWidth + 7) / 8;
        } else if (tag <= MaxLongBitpackedTag) {
            ValidateBytesAvailable(src, end, 1);
            src = SkipLongGroup(src + 1, end, tag - MaxShortBitpackedTag);
            continue;
        } else {
            ThrowBrokenSegment();
        }
        ValidateBytesAvailable(src, end, payloadSize);
        src += payloadSize;
    }
    ThrowBrokenSegment();
}

const char* DecodeList(const char* src, const char* end, ui32 postingUpperBound, TNonNullPtr<std::vector<TPosting>> postings)
{
    while (src < end) {
        auto low = static_cast<ui8>(*src++);
        if (low == TerminatorGroupTag) {
            return src;
        }
        ValidateBytesAvailable(src, end, 1);
        ui32 groupHeader = low | (static_cast<ui32>(static_cast<ui8>(*src++)) << 8);
        ui32 blockIndex = groupHeader >> GroupTagBitCount;
        auto tag = static_cast<ui8>(groupHeader & GroupTagMask);
        auto append = [&] (ui32 lineFingerprint) {
            auto posting = MakePosting(blockIndex, static_cast<TLineFingerprint>(lineFingerprint));
            if (posting > postingUpperBound || (!postings->empty() && posting <= postings->back())) {
                ThrowBrokenSegment();
            }
            postings->push_back(posting);
        };
        if (tag == GroupSize1Tag) {
            ValidateBytesAvailable(src, end, 1);
            append(static_cast<ui8>(src[0]));
            src += 1;
        } else if (tag == GroupSize2Tag) {
            ValidateBytesAvailable(src, end, 2);
            append(static_cast<ui8>(src[0]));
            append(static_cast<ui8>(src[1]));
            src += 2;
        } else if (tag == BitmapGroupTag) {
            ValidateBytesAvailable(src, end, BitmapByteSize);
            for (int word = 0; word < BitmapByteSize / 8; ++word) {
                auto bits = ReadUnaligned<ui64>(src + word * 8);
                while (bits != 0) {
                    append(word * 64 + std::countr_zero(bits));
                    bits &= bits - 1;
                }
            }
            src += BitmapByteSize;
        } else if (tag <= MaxLongBitpackedTag) {
            bool isShort = tag <= MaxShortBitpackedTag;
            int bitWidth = isShort ? (tag & 7) + 1 : tag - MaxShortBitpackedTag;
            int remaining = isShort ? (tag >> 3) + 2 : std::numeric_limits<int>::max();
            ui32 mask = (1U << bitWidth) - 1;
            ValidateBytesAvailable(src, end, 1);
            ui32 lineFingerprint = static_cast<ui8>(*src++);
            append(lineFingerprint);
            int bitOffset = 0;
            while (remaining-- > 0) {
                ValidateBytesAvailable(src, end, 2);
                ui32 value = (ReadUnaligned<ui16>(src) >> bitOffset) & mask;
                bitOffset += bitWidth;
                if (bitOffset >= 8) {
                    bitOffset -= 8;
                    ++src;
                }
                if (!isShort && value == 0) {
                    break;
                }
                lineFingerprint += value + isShort;
                append(lineFingerprint);
            }
            src += bitOffset != 0;
        } else {
            ThrowBrokenSegment();
        }
    }
    ThrowBrokenSegment();
}

ui32 ReadListSize(TNonNullPtr<const char*> src, const char* end)
{
    ui32 listSize = 0;
    try {
        *src += ReadVarUint32(*src, end, &listSize);
    } catch (const std::exception&) {
        ThrowBrokenSegment();
    }
    return listSize;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TPostingSegment::TPostingSegment(
    TSharedRef data,
    const TIndexSegmentHeader& header,
    ui32 postingUpperBound,
    EIndexFormat format)
    : TrigramCount_(header.TrigramCount)
    , PostingUpperBound_(postingUpperBound)
    , Lazy_(DecodesLazily(format))
    , Data_(std::move(data))
{
    if (header.TrigramCount < 0 || header.PostingCount < 0 || header.ByteSize != std::ssize(Data_)) {
        ThrowBrokenSegment();
    }
    if (Lazy_) {
        ListOffsets_.reserve(TrigramCount_ + 1);
        ListOffsets_.push_back(0);
    } else {
        DecodeAllLists(header.PostingCount);
        Data_.Reset();
    }
}

bool TPostingSegment::DecodesLazily(EIndexFormat format)
{
    return format == EIndexFormat::V2;
}

i64 TPostingSegment::ComputeMemoryUsage(const TIndexSegmentHeader& header, EIndexFormat format)
{
    auto listBoundsSize = (static_cast<i64>(header.TrigramCount) + 1) * static_cast<i64>(sizeof(i64));
    auto postingsSize = DecodesLazily(format)
        ? 0
        : static_cast<i64>(header.PostingCount) * static_cast<i64>(sizeof(TPosting));
    return static_cast<i64>(header.ByteSize) + listBoundsSize + postingsSize;
}

TRange<TPosting> TPostingSegment::GetList(int index)
{
    if (index < 0 || index >= TrigramCount_) {
        ThrowBrokenSegment();
    }
    if (!Lazy_) {
        return TRange<TPosting>(Postings_.data() + ListStarts_[index], Postings_.data() + ListStarts_[index + 1]);
    }
    if (auto it = DecodedLists_.find(index); it != DecodedLists_.end()) {
        return it->second;
    }
    const char* begin = Data_.Begin();
    const char* end = Data_.End();
    while (std::ssize(ListOffsets_) <= index) {
        ListOffsets_.push_back(SkipList(begin + ListOffsets_.back(), end) - begin);
    }
    std::vector<TPosting> list;
    const char* listEnd = DecodeList(begin + ListOffsets_[index], end, PostingUpperBound_, GetPtr(list));
    if (std::ssize(ListOffsets_) == index + 1) {
        ListOffsets_.push_back(listEnd - begin);
    }
    list.shrink_to_fit();
    return DecodedLists_.emplace(index, std::move(list)).first->second;
}

void TPostingSegment::DecodeAllLists(int postingCount)
{
    const char* src = Data_.Begin();
    const char* end = Data_.End();
    auto universeSize = static_cast<ui64>(PostingUpperBound_) + 1;
    auto maxBitWidth = static_cast<i64>(std::bit_width(universeSize));
    std::vector<char> tail;
    Postings_.reserve(postingCount);
    ListStarts_.reserve(TrigramCount_ + 1);
    ListStarts_.push_back(0);
    for (int index = 0; index < TrigramCount_; ++index) {
        auto listSize = ReadListSize(GetPtr(src), end);
        auto listBegin = std::ssize(Postings_);
        if (listSize > universeSize || listSize > postingCount - listBegin) {
            ThrowBrokenSegment();
        }
        Postings_.resize(listBegin + listSize);
        TMutableRange<TPosting> list(Postings_.data() + listBegin, listSize);
        auto maxByteSize = (static_cast<i64>(listSize) * maxBitWidth + 7) / 8;
        if (end - src >= maxByteSize + BitReaderSlackSize) {
            TBitReader reader(src);
            InterpolativeDecode(&reader, list, 0, PostingUpperBound_);
            src = reader.Finish();
        } else {
            tail.assign(maxByteSize + BitReaderSlackSize, 0);
            std::copy(src, end, tail.begin());
            TBitReader reader(tail.data());
            InterpolativeDecode(&reader, list, 0, PostingUpperBound_);
            auto consumed = reader.Finish() - tail.data();
            if (consumed > end - src) {
                ThrowBrokenSegment();
            }
            src += consumed;
        }
        ListStarts_.push_back(std::ssize(Postings_));
    }
    if (std::ssize(Postings_) != postingCount) {
        ThrowBrokenSegment();
    }
}

////////////////////////////////////////////////////////////////////////////////

TTrindexReader::TTrindexReader(
    TFile file,
    i64 logSize,
    int maxFrameCount,
    NIO::TReadAdvisor readAdvisor,
    TReadThrottler readThrottler,
    TStopChecker stopChecker)
    : File_(std::move(file))
    , ReadThrottler_(std::move(readThrottler))
    , StopChecker_(std::move(stopChecker))
    , IndexSize_(File_.GetLength())
    , Format_(ReadFormat())
    , ReadAdvisor_(std::move(readAdvisor))
{
    ReadChunkHeaders(logSize, maxFrameCount);
}

bool TTrindexReader::IsStopped() const
{
    return StopChecker_ && StopChecker_();
}

EIndexFormat TTrindexReader::GetFormat() const
{
    return Format_;
}

int TTrindexReader::GetChunkCount() const
{
    return static_cast<int>(std::ssize(ChunkHeaders_));
}

const TChunkIndexHeader& TTrindexReader::GetChunkHeader(int index) const
{
    return ChunkHeaders_[index];
}

TTrindexChunk TTrindexReader::ReadChunk(int index) const
{
    TTrindexChunk chunk;
    chunk.Offset = ChunkOffsets_[index];
    chunk.Header = ChunkHeaders_[index];
    const auto& header = chunk.Header;

    i64 tablesOffset = GetTablesOffset(index);
    i64 tablesSize = ComputeTablesSize(header);
    std::vector<char> tables(tablesSize + sizeof(TTrigram) - TrigramByteSize);
    Read(tables.data(), tablesSize, tablesOffset);

    const char* current = tables.data();
    chunk.Trigrams.resize(header.TrigramCount);
    for (auto& trigram : chunk.Trigrams) {
        trigram = ReadTrigram(current);
        current += TrigramByteSize;
    }
    chunk.Frames = ParseTable<TFrameHeader>(GetPtr(current), header.FrameCount);
    chunk.Blocks = ParseTable<TBlockHeader>(GetPtr(current), header.BlockCount);
    chunk.Segments = ParseTable<TIndexSegmentHeader>(GetPtr(current), header.SegmentCount);

    i64 chunkEnd = header.InputStartOffset + header.InputSize;
    i64 frameEnd = header.InputStartOffset;
    i64 lineCount = 0;
    i64 blockCount = 0;
    for (int frameIndex = 0; frameIndex < header.FrameCount; ++frameIndex) {
        const auto& frame = chunk.Frames[frameIndex];
        if (frame.InputStartOffset != frameEnd && frame.InputStartOffset != frameEnd + SyncTagSize) {
            ThrowInconsistentChunk(index);
        }
        bool empty = frame.InputSize == 0 && frame.LineCount == 0 && frame.BlockCount == 0;
        if ((frame.InputSize <= 0 && !empty) || frame.InputSize > chunkEnd - frame.InputStartOffset) {
            ThrowInconsistentChunk(index);
        }
        if (frame.BlockCount < 0 || frame.BlockCount > header.BlockCount - blockCount) {
            ThrowInconsistentChunk(index);
        }
        i64 frameLineCount = 0;
        for (i64 blockIndex = blockCount; blockIndex < blockCount + frame.BlockCount; ++blockIndex) {
            auto blockLineCount = chunk.Blocks[blockIndex].LineCount;
            if (blockLineCount < 0) {
                ThrowInconsistentChunk(index);
            }
            frameLineCount += blockLineCount;
        }
        if (frameLineCount != frame.LineCount) {
            ThrowInconsistentChunk(index);
        }
        frameEnd = frame.InputStartOffset + frame.InputSize;
        lineCount += frame.LineCount;
        blockCount += frame.BlockCount;
    }
    if (lineCount != header.LineCount || blockCount != header.BlockCount) {
        ThrowInconsistentChunk(index);
    }
    if (chunkEnd != frameEnd && chunkEnd != frameEnd + SyncTagSize) {
        ThrowInconsistentChunk(index);
    }

    i64 segmentsOffset = tablesOffset + tablesSize;
    i64 trigramCount = 0;
    i64 segmentsSize = 0;
    chunk.SegmentOffsets.reserve(header.SegmentCount);
    chunk.SegmentFirstTrigram.reserve(header.SegmentCount + 1);
    for (const auto& segment : chunk.Segments) {
        if (segment.TrigramCount < 0 || segment.PostingCount < 0 || segment.ByteSize < 0) {
            ThrowInconsistentChunk(index);
        }
        chunk.SegmentOffsets.push_back(segmentsOffset + segmentsSize);
        chunk.SegmentFirstTrigram.push_back(static_cast<int>(trigramCount));
        trigramCount += segment.TrigramCount;
        segmentsSize += segment.ByteSize;
    }
    chunk.SegmentFirstTrigram.push_back(static_cast<int>(trigramCount));
    if (trigramCount != header.IndexedTrigramCount || segmentsSize != header.SegmentsSize) {
        ThrowInconsistentChunk(index);
    }
    return chunk;
}

TPostingSegment TTrindexReader::ReadSegment(const TTrindexChunk& chunk, int segmentIndex) const
{
    const auto& header = chunk.Segments[segmentIndex];
    auto buffer = TSharedMutableRef::Allocate<TTrindexSegmentTag>(header.ByteSize, {.InitializeStorage = false});
    Read(buffer.Begin(), header.ByteSize, chunk.SegmentOffsets[segmentIndex]);
    return TPostingSegment(buffer, header, GetPostingUpperBound(chunk), Format_);
}

void TTrindexReader::AdviseTables(int chunkIndex) const
{
    Advise(GetTablesOffset(chunkIndex), ComputeTablesSize(ChunkHeaders_[chunkIndex]));
}

void TTrindexReader::AdviseSegment(const TTrindexChunk& chunk, int segmentIndex) const
{
    Advise(chunk.SegmentOffsets[segmentIndex], chunk.Segments[segmentIndex].ByteSize);
}

i64 TTrindexReader::ComputeChunkMemoryUsage(const TChunkIndexHeader& header)
{
    auto segmentCount = static_cast<i64>(header.SegmentCount);
    auto unpackedTrigramsSize = static_cast<i64>(header.TrigramCount) *
        static_cast<i64>(sizeof(TTrigram) - TrigramByteSize);
    auto segmentPositionsSize = segmentCount * static_cast<i64>(sizeof(i64)) + (segmentCount + 1) * static_cast<i64>(sizeof(int));
    return 2 * ComputeTablesSize(header) + unpackedTrigramsSize + segmentPositionsSize;
}

int TTrindexReader::FindSegment(const TTrindexChunk& chunk, int trigramPosition)
{
    auto it = std::upper_bound(chunk.SegmentFirstTrigram.begin(), chunk.SegmentFirstTrigram.end(), trigramPosition);
    return static_cast<int>(std::distance(chunk.SegmentFirstTrigram.begin(), it)) - 1;
}

ui32 TTrindexReader::GetPostingUpperBound(const TTrindexChunk& chunk)
{
    return static_cast<ui32>(chunk.Header.BlockCount) * (LineFingerprintMask + 1) - 1;
}

i64 TTrindexReader::ComputeTablesSize(const TChunkIndexHeader& header)
{
    return static_cast<i64>(header.TrigramCount) * TrigramByteSize +
        static_cast<i64>(header.FrameCount) * static_cast<i64>(sizeof(TFrameHeader)) +
        static_cast<i64>(header.BlockCount) * static_cast<i64>(sizeof(TBlockHeader)) +
        static_cast<i64>(header.SegmentCount) * static_cast<i64>(sizeof(TIndexSegmentHeader));
}

i64 TTrindexReader::GetTablesOffset(int chunkIndex) const
{
    return ChunkOffsets_[chunkIndex] + sizeof(TChunkIndexHeader);
}

void TTrindexReader::Advise(i64 offset, i64 size) const
{
    if (size <= 0 || IsStopped()) {
        return;
    }
    if (ReadAdvisor_) {
        ReadAdvisor_(offset, size);
    } else {
        NIO::PrefetchWithThrottler(File_, offset, size, EReadSource::Index, ReadThrottler_);
    }
}

void TTrindexReader::Read(void* buffer, i64 size, i64 offset) const
{
    if (NIO::PreadWithThrottler(File_, buffer, size, offset, EReadSource::Index, ReadThrottler_) != size) {
        ThrowTruncated();
    }
}

EIndexFormat TTrindexReader::ReadFormat() const
{
    if (IndexSize_ < static_cast<i64>(sizeof(TIndexFileHeader))) {
        ThrowTruncated();
    }
    TIndexFileHeader header;
    Read(&header, sizeof(header), 0);
    return GetIndexFormatFromSignature(header.Signature);
}

void TTrindexReader::ReadChunkHeaders(i64 logSize, int maxFrameCount)
{
    i64 offset = sizeof(TIndexFileHeader);
    i64 logOffset = 0;
    i64 frameCount = 0;
    while (offset < IndexSize_ && !IsStopped()) {
        auto chunkIndex = GetChunkCount();
        if (IndexSize_ - offset < static_cast<i64>(sizeof(TChunkIndexHeader))) {
            ThrowTruncated();
        }
        TChunkIndexHeader header;
        Read(&header, sizeof(header), offset);
        if (IsStopped()) {
            return;
        }
        if (!HasValidCounts(header)) {
            ThrowInconsistentChunk(chunkIndex);
        }
        frameCount += header.FrameCount;
        if (frameCount > maxFrameCount) {
            THROW_ERROR_EXCEPTION("Log index has more than %v frames", maxFrameCount);
        }
        i64 chunkSize = sizeof(TChunkIndexHeader) + ComputeTablesSize(header);
        if (IndexSize_ - offset < chunkSize || IndexSize_ - offset - chunkSize < header.SegmentsSize) {
            ThrowTruncated();
        }
        if (header.InputStartOffset != logOffset || header.InputSize > logSize - logOffset) {
            ThrowNotCovering();
        }
        ChunkOffsets_.push_back(offset);
        ChunkHeaders_.push_back(header);
        offset += chunkSize + header.SegmentsSize;
        logOffset += header.InputSize;
    }
    bool covered = ChunkHeaders_.empty()
        ? logSize == 0
        : logOffset == logSize || logOffset == logSize - SyncTagSize;
    if (!covered && !IsStopped()) {
        ThrowNotCovering();
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
