#pragma once

#include <yt/yt/ytlib/chunk_client/public.h>

#include <library/cpp/yt/memory/range.h>

namespace NYT::NTableClient {

////////////////////////////////////////////////////////////////////////////////

//! A nonempty chunk-relative interval in one occurrence of a chunk in a table.
struct TTableChunkRowRange
{
    ssize_t ChunkSpecIndex = 0;
    i64 LowerRowIndex = 0;
    i64 UpperRowIndex = 0;

    //! The source must be the base slice for this occurrence and the desired column projection.
    NChunkClient::TInputChunkSlicePtr CreateChunkSlice(const NChunkClient::TInputChunkSlice& source) const;
};

//! Indexes the occurrences returned by a single covering fetch for a static table.
class TTableRowRangeIndex
{
public:
    explicit TTableRowRangeIndex(const std::vector<NChunkClient::NProto::TChunkSpec>& chunkSpecs);

    //! Counts the chunk occurrences intersecting the interval without materializing its slices.
    ssize_t GetChunkCount(i64 lowerRowIndex, std::optional<i64> upperRowIndex) const;

    //! Intersects a table-relative half-open interval with the indexed chunks, in table order.
    std::vector<TTableChunkRowRange> Slice(i64 lowerRowIndex, std::optional<i64> upperRowIndex) const;

private:
    struct TEntry
    {
        ssize_t ChunkSpecIndex = 0;
        i64 TableRowIndex = 0;
        i64 Begin = 0;
        i64 End = 0;
    };

    std::vector<TEntry> Entries_;

    TRange<TEntry> FindEntries(i64 lowerRowIndex, i64 upperRowIndex) const;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableClient
