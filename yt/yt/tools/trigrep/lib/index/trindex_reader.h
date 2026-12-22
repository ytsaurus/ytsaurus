#pragma once

#include "format.h"
#include "private.h"

#include <yt/yt/tools/trigrep/lib/search.h>

#include <yt/yt/tools/trigrep/lib/io/public.h>

#include <library/cpp/yt/memory/range.h>
#include <library/cpp/yt/memory/ref.h>

#include <util/generic/hash.h>

#include <util/system/file.h>

#include <vector>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

struct TTrindexChunk
{
    i64 Offset = 0;
    TChunkIndexHeader Header;
    std::vector<TTrigram> Trigrams;
    std::vector<TFrameHeader> Frames;
    std::vector<TBlockHeader> Blocks;
    std::vector<TIndexSegmentHeader> Segments;
    std::vector<i64> SegmentOffsets;
    std::vector<int> SegmentFirstTrigram;
};

////////////////////////////////////////////////////////////////////////////////

class TPostingSegment
{
public:
    TPostingSegment(
        TSharedRef data,
        const TIndexSegmentHeader& header,
        ui32 postingUpperBound,
        EIndexFormat format);

    static bool DecodesLazily(EIndexFormat format);
    static i64 ComputeMemoryUsage(const TIndexSegmentHeader& header, EIndexFormat format);

    TRange<TPosting> GetList(int index);

private:
    const int TrigramCount_;
    const ui32 PostingUpperBound_;
    const bool Lazy_;

    std::vector<TPosting> Postings_;
    std::vector<i64> ListStarts_;

    TSharedRef Data_;
    std::vector<i64> ListOffsets_;
    THashMap<int, std::vector<TPosting>> DecodedLists_;

    void DecodeAllLists(int postingCount);
};

////////////////////////////////////////////////////////////////////////////////

class TTrindexReader
{
public:
    TTrindexReader(
        TFile file,
        i64 logSize,
        int maxFrameCount,
        NIO::TReadAdvisor readAdvisor = {},
        TReadThrottler readThrottler = {},
        TStopChecker stopChecker = {});

    bool IsStopped() const;

    EIndexFormat GetFormat() const;
    int GetChunkCount() const;
    const TChunkIndexHeader& GetChunkHeader(int index) const;
    TTrindexChunk ReadChunk(int index) const;
    TPostingSegment ReadSegment(const TTrindexChunk& chunk, int segmentIndex) const;

    void AdviseTables(int chunkIndex) const;
    void AdviseSegment(const TTrindexChunk& chunk, int segmentIndex) const;

    static i64 ComputeChunkMemoryUsage(const TChunkIndexHeader& header);
    static int FindSegment(const TTrindexChunk& chunk, int trigramPosition);
    static ui32 GetPostingUpperBound(const TTrindexChunk& chunk);

private:
    const TFile File_;
    const TReadThrottler ReadThrottler_;
    const TStopChecker StopChecker_;
    const i64 IndexSize_;
    const EIndexFormat Format_;
    const NIO::TReadAdvisor ReadAdvisor_;

    std::vector<i64> ChunkOffsets_;
    std::vector<TChunkIndexHeader> ChunkHeaders_;

    static i64 ComputeTablesSize(const TChunkIndexHeader& header);

    i64 GetTablesOffset(int chunkIndex) const;
    void Advise(i64 offset, i64 size) const;
    void Read(void* buffer, i64 size, i64 offset) const;
    EIndexFormat ReadFormat() const;
    void ReadChunkHeaders(i64 logSize, int maxFrameCount);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
