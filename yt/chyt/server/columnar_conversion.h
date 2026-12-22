#pragma once

#include "private.h"

#include <yt/yt/client/table_client/public.h>
#include <yt/yt/client/table_client/row_batch.h>

#include <Core/Block.h>

#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnString.h>

#include <util/generic/function_ref.h>

#include <optional>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

void VisitNullableIntegerYTColumnValues(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    TFunctionRef<void(std::optional<ui64>)> visitor);
void VisitNullableStringLikeYTColumnValues(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    TFunctionRef<void(std::optional<TStringBuf>)> visitor);
void VisitNullableBooleanYTColumnValues(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    TFunctionRef<void(std::optional<bool>)> visitor);
void VisitNullableFloatYTColumnValues(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    TFunctionRef<void(std::optional<float>)> visitor);
void VisitNullableDoubleYTColumnValues(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    TFunctionRef<void(std::optional<double>)> visitor);

DB::ColumnString::MutablePtr ConvertStringLikeYTColumnToCHColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint);
DB::MutableColumnPtr ConvertStringLikeYTColumnToLowCardinalityCHColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    bool insideOptional);
DB::MutableColumnPtr ConvertBooleanYTColumnToCHColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn);
DB::MutableColumnPtr ConvertDoubleYTColumnToCHColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn);
DB::MutableColumnPtr ConvertFloatYTColumnToCHColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn);
DB::MutableColumnPtr ConvertIntegerYTColumnToCHColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn,
    NTableClient::ESimpleLogicalValueType type);
DB::MutableColumnPtr ConvertTzYTColumnToCHPlainColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    NTableClient::ESimpleLogicalValueType type);
std::pair<DB::MutableColumnPtr, DB::MutableColumnPtr> ConvertTzYTColumnToCHTupleColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    NTableClient::ESimpleLogicalValueType type);
DB::MutableColumnPtr ConvertIntegerYTColumnToLowCardinalityCHColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn,
    NTableClient::ESimpleLogicalValueType type,
    bool insideOptional);
DB::MutableColumnPtr ConvertNullYTColumnToCHColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn);
DB::ColumnUInt8::MutablePtr BuildNullBytemapForCHColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn);
DB::ColumnString::MutablePtr ConvertCHColumnToAny(
    const DB::IColumn& column,
    NTableClient::ESimpleLogicalValueType type,
    EExtendedYsonFormat ysonFormat = EExtendedYsonFormat::Binary);

// Reduces filter column to size of dictionary in dictionary or rle encoding,
// to filter unique values wihout materialization when distinct read optimization is used.
void ReduceFilterToDistinct(
    DB::IColumn::Filter* filter,
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& ytColumn);
// Gets values column from dict or rle encoded column for distinct read optimization.
const NTableClient::IUnversionedColumnarRowBatch::TColumn* UnwrapSimpleDistinctColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn* ytColumn);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
