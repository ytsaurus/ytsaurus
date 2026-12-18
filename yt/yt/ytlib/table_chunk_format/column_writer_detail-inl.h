#ifndef COLUMN_WRITER_DETAIL_INL_H_
#error "Direct inclusion of this file is not allowed, include column_writer_detail.h"
// For the sake of sane code completion.
#include "column_writer_detail.h"
#endif

#include "helpers.h"

#include <yt/yt/client/table_client/logical_type.h>

#include <limits>
#include <ranges>

namespace NYT::NTableChunkFormat {

////////////////////////////////////////////////////////////////////////////////

using TIgnoreColumnValue = decltype([] (const NTableClient::TUnversionedValue&) { });

////////////////////////////////////////////////////////////////////////////////

template <class TRow>
auto GetColumnValues(TRange<TRow> rows, int columnIndex)
{
    return std::ranges::iota_view<i64, i64>(0, std::ssize(rows)) |
        std::views::transform([=] (i64 index) -> decltype(auto) {
            return GetUnversionedValue(rows[index], columnIndex);
        });
}

////////////////////////////////////////////////////////////////////////////////

inline auto GetColumnValues(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& column,
    i64 startIndex,
    i64 valueCount)
{
    auto type = NTableClient::GetWireType(
        column.Dictionary ? column.Dictionary->ValueColumn->Type : column.Type);
    return std::views::iota(startIndex, startIndex + valueCount) |
        std::views::transform([&column, type] (i64 index) {
            return NTableClient::ReadColumnarValue(column, index, type);
        });
}

////////////////////////////////////////////////////////////////////////////////

// TODO(coteeq): This may be batched once we get rid of the external onValue in concrete writers.
template <class TConsumer>
void AppendDenseColumnarValues(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& column,
    i64 startIndex,
    i64 valueCount,
    TFunctionRef<void(NTableClient::TUnversionedValue)> onValue,
    TConsumer consume,
    TBitmapOutput* nullBitmap)
{
    constexpr int WordBitCount = std::numeric_limits<ui64>::digits;

    auto type = NTableClient::GetWireType(column.Type);
    ui64 nullBits = 0;
    for (i64 valueIndex = 0; valueIndex < valueCount; ++valueIndex) {
        auto value = NTableClient::ReadColumnarValue(column, startIndex + valueIndex, type);
        onValue(value);
        auto bitIndex = valueIndex % WordBitCount;
        nullBits |= static_cast<ui64>(value.Type == NTableClient::EValueType::Null) << bitIndex;
        consume(valueIndex, value);
        if (bitIndex == WordBitCount - 1) {
            nullBitmap->AppendBits(nullBits, WordBitCount);
            nullBits = 0;
        }
    }
    if (auto remainingBitCount = valueCount % WordBitCount) {
        nullBitmap->AppendBits(nullBits, remainingBitCount);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableChunkFormat
