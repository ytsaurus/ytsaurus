#include "table_row_range_index.h"

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/input_chunk.h>
#include <yt/yt/ytlib/chunk_client/input_chunk_slice.h>

#include <library/cpp/int128/int128.h>

#include <library/cpp/iterator/enumerate.h>

#include <algorithm>
#include <iterator>
#include <limits>

namespace NYT::NTableClient {

using namespace NChunkClient;

using NChunkClient::NProto::TChunkSpec;
using NChunkClient::NProto::TMiscExt;

////////////////////////////////////////////////////////////////////////////////

TInputChunkSlicePtr TTableChunkRowRange::CreateChunkSlice(const TInputChunkSlice& source) const
{
    i64 sourceBegin = source.LowerLimit().RowIndex.value_or(0);
    i64 sourceEnd = source.UpperLimit().RowIndex.value_or(source.GetInputChunk()->GetTotalRowCount());
    YT_VERIFY(sourceBegin <= LowerRowIndex && LowerRowIndex < UpperRowIndex && UpperRowIndex <= sourceEnd);

    auto slice = CreateInputChunkSlice(source);
    slice->LowerLimit().RowIndex = LowerRowIndex;
    slice->UpperLimit().RowIndex = UpperRowIndex;

    i64 rowCount = UpperRowIndex - LowerRowIndex;
    i64 sourceRowCount = sourceEnd - sourceBegin;
    auto scaleSize = [&] (i64 size) -> i64 {
        if (rowCount == sourceRowCount) {
            return size;
        }
        auto scaledSize = static_cast<i64>(static_cast<i128>(size) * rowCount / sourceRowCount);
        return std::max<i64>(1, scaledSize);
    };
    slice->OverrideSize(
        rowCount,
        scaleSize(source.GetDataWeight()),
        scaleSize(source.GetCompressedDataSize()),
        scaleSize(source.GetUncompressedDataSize()));
    return slice;
}

////////////////////////////////////////////////////////////////////////////////

TTableRowRangeIndex::TTableRowRangeIndex(const std::vector<TChunkSpec>& chunkSpecs)
{
    Entries_.reserve(chunkSpecs.size());
    for (const auto& [index, spec] : SEnumerate(chunkSpecs)) {
        if (!spec.has_table_row_index() || spec.row_index_is_absolute()) {
            THROW_ERROR_EXCEPTION("Expected a table row index and chunk-relative limits in chunk spec %v", index);
        }
        auto miscExt = FindProtoExtension<TMiscExt>(spec.chunk_meta().extensions());
        if (!miscExt || !miscExt->has_row_count()) {
            THROW_ERROR_EXCEPTION("Missing physical row count in chunk spec %v", index);
        }
        i64 tableRowIndex = spec.table_row_index();
        i64 physicalRowCount = miscExt->row_count();
        i64 lower = spec.lower_limit().row_index();
        i64 upper = spec.upper_limit().has_row_index() ? spec.upper_limit().row_index() : physicalRowCount;
        if (tableRowIndex < 0 || lower < 0 || upper < lower || upper > physicalRowCount ||
            upper > std::numeric_limits<i64>::max() - tableRowIndex)
        {
            THROW_ERROR_EXCEPTION("Invalid row bounds in chunk spec %v", index)
                .With("table_row_index", tableRowIndex)
                .With("physical_row_count", physicalRowCount)
                .With("lower_row_index", lower)
                .With("upper_row_index", upper);
        }
        if (lower < upper) {
            Entries_.push_back({
                .ChunkSpecIndex = index,
                .TableRowIndex = tableRowIndex,
                .Begin = tableRowIndex + lower,
                .End = tableRowIndex + upper,
            });
        }
    }

    std::ranges::sort(Entries_, {}, &TEntry::Begin);
    auto overlapIt = std::ranges::adjacent_find(Entries_, [] (const TEntry& lhs, const TEntry& rhs) {
        return lhs.End > rhs.Begin;
    });
    if (overlapIt != Entries_.end()) {
        THROW_ERROR_EXCEPTION("Overlapping table row ranges in chunk specs %v and %v",
            overlapIt->ChunkSpecIndex,
            std::next(overlapIt)->ChunkSpecIndex);
    }
}

TRange<TTableRowRangeIndex::TEntry> TTableRowRangeIndex::FindEntries(i64 lowerRowIndex, i64 upperRowIndex) const
{
    if (lowerRowIndex < 0 || upperRowIndex < 0) {
        THROW_ERROR_EXCEPTION("Table row indices must be nonnegative");
    }
    if (upperRowIndex <= lowerRowIndex) {
        return {};
    }

    auto entries = TRange(Entries_);
    auto firstIt = std::ranges::upper_bound(entries, lowerRowIndex, {}, &TEntry::End);
    auto lastIt = std::ranges::lower_bound(firstIt, entries.End(), upperRowIndex, {}, &TEntry::Begin);
    return {firstIt, lastIt};
}

ssize_t TTableRowRangeIndex::GetChunkCount(i64 lowerRowIndex, std::optional<i64> upperRowIndex) const
{
    i64 end = upperRowIndex.value_or(std::numeric_limits<i64>::max());
    return std::ssize(FindEntries(lowerRowIndex, end));
}

std::vector<TTableChunkRowRange> TTableRowRangeIndex::Slice(
    i64 lowerRowIndex,
    std::optional<i64> upperRowIndex) const
{
    i64 end = upperRowIndex.value_or(std::numeric_limits<i64>::max());
    auto entries = FindEntries(lowerRowIndex, end);
    std::vector<TTableChunkRowRange> result;
    result.reserve(entries.Size());
    for (const auto& entry : entries) {
        result.push_back({
            .ChunkSpecIndex = entry.ChunkSpecIndex,
            .LowerRowIndex = std::max(lowerRowIndex, entry.Begin) - entry.TableRowIndex,
            .UpperRowIndex = std::min(end, entry.End) - entry.TableRowIndex,
        });
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableClient
