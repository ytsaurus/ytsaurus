#pragma once

#include "public.h"

#include <yt/yt_proto/yt/client/table_chunk_format/proto/column_meta.pb.h>

#include <yt/yt/ytlib/table_client/public.h>

#include <yt/yt/client/table_client/row_batch.h>

#include <library/cpp/yt/memory/ref.h>

#include <util/generic/function_ref.h>

namespace NYT::NTableChunkFormat {

////////////////////////////////////////////////////////////////////////////////

struct IColumnWriterBase
    : public TNonCopyable
{
    virtual ~IColumnWriterBase() = default;

    // Returns segment block meta.
    virtual TSharedRef FinishBlock(int blockIndex) = 0;

    //! For testing purposes.
    virtual void FinishCurrentSegment() = 0;

    virtual i32 GetCurrentSegmentSize() const = 0;
    virtual const NProto::TColumnMeta& ColumnMeta() const = 0;
    virtual i64 GetMetaSize() const = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct IValueColumnWriter
    : public IColumnWriterBase
{
    //! Batch interface for writing values from several rows at once.
    virtual void WriteVersionedValues(TRange<NTableClient::TVersionedRow> rows) = 0;

    //! Batch interface for writing values from several rows at once.
    virtual void WriteUnversionedValues(TRange<NTableClient::TUnversionedRow> rows) = 0;

    //! |startIndex| is relative to #TColumn::StartIndex.
    //! Calls |onValue| once per value, before encoding it.
    //! This callback is a side channel for validation and statistics, avoiding a separate
    //! decoding pass; it does not supply or modify the values being encoded.
    virtual void WriteColumnarValues(
        const NTableClient::IUnversionedColumnarRowBatch::TColumn& column,
        i64 startIndex,
        i64 valueCount,
        TFunctionRef<void(NTableClient::TUnversionedValue)> onValue) = 0;
};

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<IValueColumnWriter> CreateUnversionedColumnWriter(
    int columnIndex,
    const NTableClient::TColumnSchema& columnSchema,
    TDataBlockWriter* blockWriter,
    IMemoryUsageTrackerPtr memoryUsageTracker,
    bool serializeFloatsAsDoubles = false,
    int maxValueCount = DefaultMaxSegmentValueCount);

std::unique_ptr<IValueColumnWriter> CreateVersionedColumnWriter(
    int columnId,
    const NTableClient::TColumnSchema& columnSchema,
    TDataBlockWriter* blockWriter,
    IMemoryUsageTrackerPtr memoryUsageTracker,
    int maxValueCount = DefaultMaxSegmentValueCount);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableChunkFormat
