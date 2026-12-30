#pragma once

#include "format.h"

#include <yt/yt/tools/trigrep/lib/io/public.h>

#include <util/generic/size_literals.h>

#include <util/stream/output.h>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

constexpr i64 DefaultChunkSize = 1_GBs;
constexpr i64 DefaultBlockSize = 1_MBs;
constexpr i64 DefaultIndexSegmentSize = 64_KBs;
constexpr double DefaultIndexSizeFactor = 0.1;

struct TBuildIndexOptions
{
    i64 ChunkSize = DefaultChunkSize;
    i64 BlockSize = DefaultBlockSize;
    i64 IndexSegmentSize = DefaultIndexSegmentSize;
    double IndexSizeFactor = DefaultIndexSizeFactor;
    EIndexFormat Format = DefaultIndexFormat;
};

struct IIndexBuilderCallbacks
{
    virtual ~IIndexBuilderCallbacks() = default;

    virtual void OnProgress(i64 bytesIndexed, i64 bytesTotal) = 0;
};

void BuildIndex(
    NIO::ISequentialReader* reader,
    IOutputStream* output,
    const TBuildIndexOptions& options,
    IIndexBuilderCallbacks* callbacks);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
