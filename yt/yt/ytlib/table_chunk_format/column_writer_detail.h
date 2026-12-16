#pragma once

#include "column_writer.h"
#include "private.h"

#include <yt/yt/ytlib/columnar_chunk_format/prepared_meta.h>

#include <yt/yt/core/misc/bitmap.h>
#include <yt/yt/core/misc/memory_usage_tracker.h>

#include <library/cpp/yt/memory/ref.h>

namespace NYT::NTableChunkFormat {

////////////////////////////////////////////////////////////////////////////////

//! Returns a lazy STL view, not an owning buffer or a materialized TRange.
//! The underlying rows and values must outlive the view.
template <class TRow>
auto GetColumnValues(TRange<TRow> rows, int columnIndex);

//! Returns a lazy STL view borrowing |column| and its buffers; they must outlive the view.
inline auto GetColumnValues(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& column,
    i64 startIndex,
    i64 valueCount);

template <class TConsumer>
void AppendDenseColumnarValues(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& column,
    i64 startIndex,
    i64 valueCount,
    TFunctionRef<void(NTableClient::TUnversionedValue)> onValue,
    TConsumer consume,
    TBitmapOutput* nullBitmap);

////////////////////////////////////////////////////////////////////////////////

class TColumnWriterBase
    : public IValueColumnWriter
{
public:
    TColumnWriterBase(
        TDataBlockWriter* blockWriter,
        IMemoryUsageTrackerPtr memoryUsageTracker);

    void WriteColumnarValues(
        const NTableClient::IUnversionedColumnarRowBatch::TColumn& column,
        i64 startIndex,
        i64 valueCount,
        TFunctionRef<void(NTableClient::TUnversionedValue)> onValue) override;

    TSharedRef FinishBlock(int blockIndex) override;

    const NProto::TColumnMeta& ColumnMeta() const override;
    i64 GetMetaSize() const override;

protected:
    TDataBlockWriter* const BlockWriter_;
    const IMemoryUsageTrackerPtr MemoryUsageTracker_;
    TMemoryUsageTrackerGuard MemoryGuard_;

    i64 RowCount_ = 0;

    i64 MetaSize_ = 0;
    NProto::TColumnMeta ColumnMeta_;
    std::vector<NProto::TSegmentMeta> CurrentBlockSegments_;
    // Segment metas are stored in block in new columnar format.
    std::vector<TSharedRef> CurrentBlockSegmentMetas_;

    void DumpSegment(TSegmentInfo* segmentInfo, TSharedRef inBlockMeta);

    i64 GetOffset() const;
};

////////////////////////////////////////////////////////////////////////////////

class TVersionedColumnWriterBase
    : public TColumnWriterBase
{
public:
    TVersionedColumnWriterBase(
        int columnId,
        const NTableClient::TColumnSchema& columnSchema,
        TDataBlockWriter* blockWriter,
        IMemoryUsageTrackerPtr memoryUsageTracker);

    i64 GetMemoryUsage() const;

    i32 GetCurrentSegmentSize() const override;

    void WriteUnversionedValues(TRange<NTableClient::TUnversionedRow> rows) override;

protected:
    const int ColumnId_;
    const bool Aggregate_;
    const bool Hunk_;

    i64 EmptyPendingRowCount_ = 0;

    std::vector<ui32> TimestampIndexes_;
    TBitmapOutput NullBitmap_;
    TBitmapOutput AggregateBitmap_;

    std::vector<ui32> ValuesPerRow_;

    TTimestampIndex MaxTimestampIndex_;


    void Reset();

    void AddValues(
        TRange<NTableClient::TVersionedRow> rows,
        std::function<bool (const NTableClient::TVersionedValue& value)> onValue);

    void DumpVersionedData(TSegmentInfo* segmentInfo, NColumnarChunkFormat::TMultiValueIndexMeta* rawIndexMeta);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableChunkFormat

#define COLUMN_WRITER_DETAIL_INL_H_
#include "column_writer_detail-inl.h"
#undef COLUMN_WRITER_DETAIL_INL_H_
