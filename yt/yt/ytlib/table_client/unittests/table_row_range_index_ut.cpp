#include <yt/yt/ytlib/table_client/table_row_range_index.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/input_chunk.h>
#include <yt/yt/ytlib/chunk_client/input_chunk_slice.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <limits>

namespace NYT::NTableClient {
namespace {

using namespace NChunkClient;
using namespace NObjectClient;

using NChunkClient::NProto::TChunkSpec;
using NChunkClient::NProto::TMiscExt;

using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

TChunkSpec MakeChunkSpec(i64 tableRowIndex, i64 rowCount)
{
    TChunkSpec spec;
    ToProto(spec.mutable_chunk_id(), MakeRandomId(EObjectType::Chunk, TCellTag(0x42)));
    spec.set_table_row_index(tableRowIndex);
    auto* meta = spec.mutable_chunk_meta();
    meta->set_type(ToProto(EChunkType::Table));
    meta->set_format(ToProto(EChunkFormat::TableUnversionedSchemalessHorizontal));

    TMiscExt miscExt;
    miscExt.set_row_count(rowCount);
    miscExt.set_data_weight(10 * rowCount);
    miscExt.set_compressed_data_size(2 * rowCount);
    miscExt.set_uncompressed_data_size(20 * rowCount);
    SetProtoExtension(meta->mutable_extensions(), miscExt);
    return spec;
}

void ExpectChunkRange(const TTableChunkRowRange& range, ssize_t specIndex, i64 lower, i64 upper)
{
    EXPECT_EQ(specIndex, range.ChunkSpecIndex);
    EXPECT_EQ(lower, range.LowerRowIndex);
    EXPECT_EQ(upper, range.UpperRowIndex);
}

TEST(TTableRowRangeIndexTest, RepeatedChunkInTableOrder)
{
    auto first = MakeChunkSpec(0, 10);
    auto second = first;
    second.set_table_row_index(10);
    TTableRowRangeIndex index({second, first});

    auto both = index.Slice(8, 14);
    ASSERT_EQ(2u, both.size());
    EXPECT_EQ(std::ssize(both), index.GetChunkCount(8, 14));
    ExpectChunkRange(both[0], 1, 8, 10);
    ExpectChunkRange(both[1], 0, 0, 4);

    auto left = index.Slice(0, 10);
    ASSERT_EQ(1u, left.size());
    EXPECT_EQ(std::ssize(left), index.GetChunkCount(0, 10));
    ExpectChunkRange(left[0], 1, 0, 10);

    auto right = index.Slice(10, std::nullopt);
    ASSERT_EQ(1u, right.size());
    EXPECT_EQ(std::ssize(right), index.GetChunkCount(10, std::nullopt));
    ExpectChunkRange(right[0], 0, 0, 10);
}

TEST(TTableRowRangeIndexTest, EmptyRangesAndGaps)
{
    auto empty = MakeChunkSpec(10, 5);
    empty.mutable_lower_limit()->set_row_index(2);
    empty.mutable_upper_limit()->set_row_index(2);
    TTableRowRangeIndex index({MakeChunkSpec(5, 5), empty, MakeChunkSpec(15, 3), MakeChunkSpec(18, 0)});

    EXPECT_TRUE(index.Slice(0, 5).empty());
    EXPECT_TRUE(index.Slice(5, 5).empty());
    EXPECT_TRUE(index.Slice(9, 6).empty());
    EXPECT_TRUE(index.Slice(10, 15).empty());
    EXPECT_TRUE(index.Slice(18, std::nullopt).empty());
    EXPECT_TRUE(TTableRowRangeIndex({}).Slice(0, std::nullopt).empty());
    EXPECT_EQ(0, index.GetChunkCount(5, 5));
    EXPECT_EQ(0, index.GetChunkCount(10, 15));
    EXPECT_EQ(0, index.GetChunkCount(18, std::nullopt));

    auto ranges = index.Slice(9, 100);
    ASSERT_EQ(2u, ranges.size());
    ExpectChunkRange(ranges[0], 0, 4, 5);
    ExpectChunkRange(ranges[1], 2, 0, 3);
}

TEST(TTableRowRangeIndexTest, DisjointFragmentsOfSameChunk)
{
    auto first = MakeChunkSpec(100, 50);
    auto last = first;
    first.mutable_upper_limit()->set_row_index(10);
    last.mutable_lower_limit()->set_row_index(40);
    TTableRowRangeIndex index({last, first});

    EXPECT_EQ(0, index.GetChunkCount(110, 140));
    EXPECT_TRUE(index.Slice(110, 140).empty());

    auto fragments = index.Slice(105, 145);
    ASSERT_EQ(2u, fragments.size());
    EXPECT_EQ(2, index.GetChunkCount(105, 145));
    ExpectChunkRange(fragments[0], 1, 5, 10);
    ExpectChunkRange(fragments[1], 0, 40, 45);
}

TEST(TTableRowRangeIndexTest, ClipFetchedRangeWithColumnProjection)
{
    auto spec = MakeChunkSpec(100, 80);
    spec.mutable_lower_limit()->set_row_index(20);
    spec.mutable_upper_limit()->set_row_index(60);
    spec.set_row_count_override(40);
    TTableRowRangeIndex index({spec});

    auto chunk = New<TInputChunk>(spec);
    chunk->SetColumnSelectivityFactor(0.5);
    chunk->SetReadSizeSelectivityFactor(0.25);
    auto source = CreateKeylessInputChunkSlice(chunk);
    const auto key = MakeUnversionedOwningRow(42);
    source->LowerLimit().KeyBound = TKeyBound::FromRow() >= key;

    auto ranges = index.Slice(135, 170);
    ASSERT_EQ(1u, ranges.size());
    ExpectChunkRange(ranges[0], 0, 35, 60);
    auto clipped = ranges[0].CreateChunkSlice(*source);
    EXPECT_EQ(source->LowerLimit().KeyBound, clipped->LowerLimit().KeyBound);
    TChunkSpec serialized;
    ToProto(&serialized, clipped, TComparator(), EDataSourceType::UnversionedTable);
    EXPECT_EQ(100, serialized.table_row_index());
    EXPECT_EQ(35, serialized.lower_limit().row_index());
    EXPECT_TRUE(serialized.lower_limit().has_key_bound_prefix());
    EXPECT_EQ(60, serialized.upper_limit().row_index());
    EXPECT_EQ(25, serialized.row_count_override());
    EXPECT_EQ(125, serialized.data_weight_override());
    EXPECT_EQ(12, serialized.compressed_data_size_override());
    EXPECT_EQ(125, serialized.uncompressed_data_size_override());

    auto whole = index.Slice(100, std::nullopt);
    ASSERT_EQ(1u, whole.size());
    ExpectChunkRange(whole[0], 0, 20, 60);
    auto fullSlice = whole[0].CreateChunkSlice(*source);
    EXPECT_EQ(40, fullSlice->GetRowCount());
    EXPECT_EQ(200, fullSlice->GetDataWeight());
    EXPECT_EQ(20, fullSlice->GetCompressedDataSize());
    EXPECT_EQ(200, fullSlice->GetUncompressedDataSize());
    EXPECT_EQ(20, source->LowerLimit().RowIndex);
    EXPECT_EQ(35, clipped->LowerLimit().RowIndex);
}

TEST(TTableRowRangeIndexTest, OpenChunkUpperLimitAndSizeOverrides)
{
    auto spec = MakeChunkSpec(100, 80);
    spec.mutable_lower_limit()->set_row_index(20);
    spec.set_row_count_override(60);
    TTableRowRangeIndex index({spec});
    auto source = CreateKeylessInputChunkSlice(New<TInputChunk>(spec));
    constexpr i64 MaxSize = std::numeric_limits<i64>::max();
    source->OverrideSize(60, MaxSize, 1, 2);

    auto ranges = index.Slice(178, std::nullopt);
    ASSERT_EQ(1u, ranges.size());
    ExpectChunkRange(ranges[0], 0, 78, 80);
    auto clipped = ranges[0].CreateChunkSlice(*source);
    EXPECT_EQ(2, clipped->GetRowCount());
    EXPECT_EQ(MaxSize / 30, clipped->GetDataWeight());
    EXPECT_EQ(1, clipped->GetCompressedDataSize());
    EXPECT_EQ(1, clipped->GetUncompressedDataSize());
}

TEST(TTableRowRangeIndexTest, InvalidRowCoordinates)
{
    auto spec = MakeChunkSpec(0, 10);
    TTableRowRangeIndex index({spec});
    EXPECT_THROW_WITH_SUBSTRING(index.Slice(-1, 2), "nonnegative");
    EXPECT_THROW_WITH_SUBSTRING(index.Slice(0, -1), "nonnegative");
    EXPECT_THROW_WITH_SUBSTRING(TTableRowRangeIndex({spec, spec}), "Overlapping");

    spec.mutable_upper_limit()->set_row_index(11);
    EXPECT_THROW_WITH_SUBSTRING(TTableRowRangeIndex({spec}), "Invalid row bounds");
    spec.clear_upper_limit();
    spec.set_table_row_index(std::numeric_limits<i64>::max() - 9);
    EXPECT_THROW_WITH_SUBSTRING(TTableRowRangeIndex({spec}), "Invalid row bounds");
    spec.set_table_row_index(0);
    spec.set_row_index_is_absolute(true);
    EXPECT_THROW_WITH_SUBSTRING(TTableRowRangeIndex({spec}), "chunk-relative");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTableClient
