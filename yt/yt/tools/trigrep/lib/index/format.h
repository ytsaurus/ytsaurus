#pragma once

#include <yt/yt/core/misc/checksum.h>

#include <library/cpp/yt/misc/enum.h>

#include <util/system/types.h>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

//! Posting-list on-disk format. V2 uses per-block bit-packed groups, V3 a joint
//! interpolative code. The reader auto-detects the format from the file
//! signature; the writer picks it explicitly.
DEFINE_ENUM(EIndexFormat,
    (V2)
    (V3)
);

constexpr EIndexFormat DefaultIndexFormat = EIndexFormat::V2;

////////////////////////////////////////////////////////////////////////////////

constexpr auto TotalTrigramCount = 1ULL << 24;
constexpr auto MaxBlocksPerChunk = 1ULL << 10;

#pragma pack(push, 1)

struct TIndexFileHeader
{
    static constexpr ui64 V2Signature = 0x32'30'30'30'30'49'52'54; // TRI00002
    static constexpr ui64 V3Signature = 0x33'30'30'30'30'49'52'54; // TRI00003

    ui64 Signature = 0;
};

struct TChunkIndexHeader
{
    i64 InputStartOffset = 0;
    i64 InputSize = 0;
    i64 FirstLineIndex = 0;
    i64 SegmentsSize = 0;
    i32 TrigramCount = 0;
    i32 IndexedTrigramCount = 0;
    i32 LineCount = 0;
    i32 FrameCount = 0;
    i32 BlockCount = 0;
    i32 SegmentCount = 0;
};

struct TFrameHeader
{
    i64 InputStartOffset = 0;
    i64 InputSize = 0;
    TChecksum Checksum = 0;
    i32 LineCount = 0;
    i32 BlockCount = 0;
};

struct TBlockHeader
{
    i32 LineCount = 0;
};

struct TIndexSegmentHeader
{
    i32 TrigramCount = 0;
    i32 PostingCount = 0;
    i32 ByteSize = 0;
};

#pragma pack(pop)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
