#include "columnar_conversion.h"

#include "config.h"
#include "helpers.h"

#include <library/cpp/iterator/enumerate.h>

#include <yt/yt/client/table_client/columnar.h>
#include <yt/yt/client/table_client/row_batch.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/library/clickhouse_functions/unescaped_yson.h>

#include <yt/yt/library/tz_types/tz_types.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnUnique.h>
#include <Columns/ColumnVector.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>

#include <functional>

namespace NYT::NClickHouseServer {

using namespace NTableClient;
using namespace NTzTypes;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ClickHouseYtLogger;

////////////////////////////////////////////////////////////////////////////////

namespace {

TRef GetNullBitmap(const IUnversionedColumnarRowBatch::TColumn& ytColumn)
{
    const auto* valueColumn = ytColumn.Rle
        ? ytColumn.Rle->ValueColumn
        : &ytColumn;
    if (valueColumn->NullBitmap) {
        return valueColumn->NullBitmap->Data;
    }
    return {};
}

template <EExtendedYsonFormat ysonFormat, class F>
DB::ColumnString::MutablePtr ConvertCHColumnToAnyByIndexImpl(const DB::IColumn& column, F func)
{
    TString ysonBuffer;
    TStringOutput ysonOutput(ysonBuffer);

    // Using IIFE for constexpr resolution of the writer (for binary YSON we use TBufferedBinaryYsonWriter,
    // for non-binary we use TExtendedYsonWriter).
    auto ysonWriter = [&] {
        if constexpr (ysonFormat == EExtendedYsonFormat::Binary) {
            return TBufferedBinaryYsonWriter(&ysonOutput);
        } else {
            return TExtendedYsonWriter(&ysonOutput, ysonFormat);
        }
    }();

    auto anyColumn = DB::ColumnString::create();
    auto& offsets = anyColumn->getOffsets();
    auto& chars = anyColumn->getChars();

    for (size_t index = 0; index < column.size(); ++index) {
        ysonBuffer.clear();
        func(index, &ysonWriter);
        ysonWriter.Flush();
        chars.insert(chars.end(), ysonBuffer.begin(), ysonBuffer.end());
        chars.push_back('\x0');
        offsets.push_back(chars.size());
    }

    return anyColumn;
}

template <EExtendedYsonFormat ysonFormat, class T, class F>
DB::ColumnString::MutablePtr ConvertCHVectorColumnToAnyImpl(const DB::IColumn& column, F func)
{
    const auto* typedColumnPtr = dynamic_cast<const DB::ColumnVector<T>*>(&column);
    YT_VERIFY(typedColumnPtr);
    const auto& typedValues = typedColumnPtr->getData();

    return ConvertCHColumnToAnyByIndexImpl<ysonFormat>(
        column,
        [&] (size_t index, auto* writer) {
            auto value = typedValues[index];
            func(value, writer);
        });
}

template <EExtendedYsonFormat ysonFormat, class F>
DB::ColumnString::MutablePtr ConvertCHStringColumnToAnyImpl(const DB::IColumn& column, F func)
{
    const auto* typedColumnPtr = dynamic_cast<const DB::ColumnString*>(&column);
    YT_VERIFY(typedColumnPtr);

    return ConvertCHColumnToAnyByIndexImpl<ysonFormat>(
        column,
        [&] (size_t index, auto* writer) {
            auto value = typedColumnPtr->getDataAt(index);
            func(TStringBuf(value.data, value.size), writer);
        });
}

template <EExtendedYsonFormat ysonFormat, class F>
DB::ColumnString::MutablePtr ConvertCHDateTime64ColumnToAnyImpl(const DB::IColumn& column, F func)
{
    const auto* typedColumnPtr = dynamic_cast<const DB::ColumnDecimal<DB::DateTime64>*>(&column);
    YT_VERIFY(typedColumnPtr);
    const auto& typedValues = typedColumnPtr->getData();

    return ConvertCHColumnToAnyByIndexImpl<ysonFormat>(
        column,
        [&] (size_t index, auto* writer) {
            auto value = typedValues[index];
            func(value, writer);
        });
}

DB::ColumnString::MutablePtr ConvertCHNothingColumnToAnyImpl(const DB::IColumn& column)
{
    auto valueCount = column.size();
    auto chColumn = DB::ColumnString::create();
    chColumn->insertManyDefaults(valueCount);
    return chColumn;
}

template <EExtendedYsonFormat ysonFormat>
DB::ColumnString::MutablePtr ConvertCHColumnToAnyImpl(const DB::IColumn& column, ESimpleLogicalValueType type)
{
    YT_TLOG_TRACE("Converting column to any")
        .With("Count", column.size())
        .With("Type", type);

    switch (type) {
        #define XX(valueType, cppType, method) \
            case ESimpleLogicalValueType::valueType: \
                return ConvertCHVectorColumnToAnyImpl<ysonFormat, cppType>( \
                    column, \
                    [] (cppType value, auto* writer) { writer->method(value); });
        XX(Int8,        DB::Int8, OnInt64Scalar)
        XX(Int16,       i16, OnInt64Scalar)
        XX(Int32,       i32, OnInt64Scalar)
        XX(Date32,      i32, OnInt64Scalar)
        XX(Int64,       i64, OnInt64Scalar)
        XX(Interval,    i64, OnInt64Scalar)
        XX(Interval64,  i64, OnInt64Scalar)

        XX(Uint8,     DB::UInt8, OnUint64Scalar)
        XX(Uint16,    ui16, OnUint64Scalar)
        XX(Uint32,    ui32, OnUint64Scalar)
        XX(Uint64,    ui64, OnUint64Scalar)
        XX(Date,      ui16, OnUint64Scalar)
        XX(Datetime,  ui32, OnUint64Scalar)
        #undef XX

        #define XX(chType, cppType) \
            case ESimpleLogicalValueType::chType: \
                return ConvertCHVectorColumnToAnyImpl<ysonFormat, cppType>( \
                    column, \
                    [] (cppType value, auto* writer) { writer->OnDoubleScalar(value); });
        XX(Float,  float )
        XX(Double, double)
        #undef XX

        #define XX(valueType, cppType, method) \
            case ESimpleLogicalValueType::valueType: \
                return ConvertCHDateTime64ColumnToAnyImpl<ysonFormat>( \
                    column, \
                    [] (cppType value, auto* writer) { writer->method(value); });
        XX(Timestamp, ui64, OnUint64Scalar)
        XX(Datetime64, i64, OnInt64Scalar)
        XX(Timestamp64, i64, OnInt64Scalar)
        #undef XX

        case ESimpleLogicalValueType::Boolean:
            return ConvertCHVectorColumnToAnyImpl<ysonFormat, DB::UInt8>(
                column,
                [] (DB::UInt8 value, auto* writer) { writer->OnBooleanScalar(value != 0); });

        case ESimpleLogicalValueType::String:
            return ConvertCHStringColumnToAnyImpl<ysonFormat>(
                column,
                [] (TStringBuf value, auto* writer) { writer->OnStringScalar(value); });

        case ESimpleLogicalValueType::Null:
        case ESimpleLogicalValueType::Void:
            return ConvertCHNothingColumnToAnyImpl(column);

        default:
            THROW_ERROR_EXCEPTION("Cannot convert CH column to %Qlv type",
                ESimpleLogicalValueType::Any);
    }
}

template <class TColumn, class... Args>
DB::MutableColumnPtr ConvertIntegerYTColumnToCHColumnImpl(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    const IUnversionedColumnarRowBatch::TColumn& ytValueColumn,
    TRange<ui32> dictionaryIndexes,
    TRange<ui64> rleIndexes,
    TRef nullBitmap,
    Args&&... args)
{
    auto chColumn = TColumn::create(ytColumn.ValueCount, std::forward<Args>(args)...);
    auto* currentOutput = chColumn->getData().data();

    auto values = ytValueColumn.GetTypedValues<ui64>();

    DecodeIntegerVector(
        ytColumn.StartIndex,
        ytColumn.StartIndex + ytColumn.ValueCount,
        ytValueColumn.Values->BaseValue,
        ytValueColumn.Values->ZigZagEncoded,
        dictionaryIndexes,
        rleIndexes,
        nullBitmap,
        [&] (auto index) {
            return values[index];
        },
        [&] (auto value) {
            *currentOutput++ = value;
        });

    return chColumn;
}

template <class T>
DB::MutableColumnPtr ConvertIntegerYTColumnToLowCardinalityCHColumnImpl(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    const IUnversionedColumnarRowBatch::TColumn& ytValueColumn,
    TRange<ui32> dictionaryIndexes,
    TRange<ui64> rleIndexes,
    bool isNullable)
{
    DB::DataTypePtr dictionaryType = std::make_shared<DB::DataTypeNumber<T>>();
    if (isNullable) {
        dictionaryType = std::make_shared<DB::DataTypeNullable>(dictionaryType);
    }

    DB::MutableColumnUniquePtr dictionaryColumn;

    auto values = ytValueColumn.GetTypedValues<ui64>();
    auto baseValue = ytValueColumn.Values->BaseValue;
    auto zigZagEncoded = ytValueColumn.Values->ZigZagEncoded;

    std::function<ui32(i64)> dictionaryIndexFetcher;
    if (dictionaryIndexes) {
        YT_TLOG_TRACE("Converting integer column with prepared dictionary to LowCardinality");

        size_t specialValueCount = isNullable ? 2 : 1;
        auto dictionaryValues = DB::ColumnVector<T>::create(values.size() + specialValueCount, 0);
        auto& dictionaryData = dictionaryValues->getData();
        i64 nextDictionaryIndex = specialValueCount;

        std::vector<ui32> indexMapping(values.size());
        for (const auto& [index, value] : Enumerate(values)) {
            auto decodedValue = DecodeIntegerValue<T>(value, baseValue, zigZagEncoded);
            // CH always stores default value in holder column at the first indexes.
            if (!decodedValue) {
                indexMapping[index] = isNullable ? 1 : 0;
                continue;
            }
            indexMapping[index] = nextDictionaryIndex;
            dictionaryData[nextDictionaryIndex++] = decodedValue;
        }
        dictionaryData.resize(nextDictionaryIndex);

        dictionaryColumn = DB::DataTypeLowCardinality::createColumnUnique(*dictionaryType, std::move(dictionaryValues));

        dictionaryIndexFetcher = [indexMapping = std::move(indexMapping)] (auto index) {
            return indexMapping[index];
        };
    } else {
        dictionaryColumn = DB::DataTypeLowCardinality::createColumnUnique(*dictionaryType);
        auto nullBitmap = GetNullBitmap(ytColumn);
        dictionaryIndexFetcher = [&, nullBitmap = nullBitmap] (auto index) {
            if (nullBitmap && GetBit(nullBitmap, index)) {
                return dictionaryColumn->getNullValueIndex();
            }
            auto decodedValue = DecodeIntegerValue<T>(values[index], baseValue, zigZagEncoded);
            return dictionaryColumn->uniqueInsert(decodedValue);
        };
    }

    auto indexesColumn = DB::DataTypeUInt32().createColumn();
    DecodeRawVector<ui32>(
        ytColumn.StartIndex,
        ytColumn.StartIndex + ytColumn.ValueCount,
        dictionaryIndexes,
        rleIndexes,
        dictionaryIndexFetcher,
        [&] (auto dictionaryIndex) {
            indexesColumn->insert(dictionaryIndex);
        });

    return DB::ColumnLowCardinality::create(
        std::move(dictionaryColumn),
        std::move(indexesColumn),
        /*is_shared*/ false);
}

auto AnalyzeColumnEncoding(const IUnversionedColumnarRowBatch::TColumn& ytColumn)
{
    TRange<ui64> rleIndexes;
    TRange<ui32> dictionaryIndexes;
    const IUnversionedColumnarRowBatch::TColumn* ytValueColumn = &ytColumn;

    if (ytValueColumn->Rle) {
        YT_VERIFY(ytValueColumn->Values);
        YT_VERIFY(ytValueColumn->Values->BaseValue == 0);
        YT_VERIFY(ytValueColumn->Values->BitWidth == 64);
        YT_VERIFY(!ytValueColumn->Values->ZigZagEncoded);
        rleIndexes = ytValueColumn->GetTypedValues<ui64>();
        ytValueColumn = ytValueColumn->Rle->ValueColumn;
    }

    if (ytValueColumn->Dictionary) {
        YT_VERIFY(ytValueColumn->Values);
        YT_VERIFY(ytValueColumn->Values->BaseValue == 0);
        YT_VERIFY(ytValueColumn->Values->BitWidth == 32);
        YT_VERIFY(!ytValueColumn->Values->ZigZagEncoded);
        dictionaryIndexes = ytValueColumn->GetTypedValues<ui32>();
        ytValueColumn = ytValueColumn->Dictionary->ValueColumn;
    }

    return std::tuple(
        ytValueColumn,
        rleIndexes,
        dictionaryIndexes);
}

template <class T>
    requires
        std::is_same_v<T, float> ||
        std::is_same_v<T, double>
DB::MutableColumnPtr ConvertFloatingPointYTColumnToCHColumn(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn)
{
    auto chColumn = DB::ColumnVector<T>::create(ytColumn.ValueCount);
    auto& chData = chColumn->getData();

    if (std::is_same_v<T, double> && ytColumn.Values->BitWidth == sizeof(float) * 8) {
        // Need to convert float to double.
        // TODO(dakovalkov): It's not optimal.
        auto relevantValues = ytColumn.GetRelevantTypedValues<float>();

        for (i64 index = 0; index < ytColumn.ValueCount; ++index) {
            chData[index] = static_cast<double>(relevantValues[index]);
        }
    } else {
        auto relevantValues = ytColumn.GetRelevantTypedValues<T>();

        ::memcpy(
            chData.data(),
            relevantValues.Begin(),
            sizeof(T) * ytColumn.ValueCount);
    }

    return chColumn;
}

template <class TConsumer>
void VisitRleDictionaryRuns(
    TRange<ui32> dictionaryIndexes,
    TRange<ui64> rleIndexes,
    i64 startIndex,
    i64 endIndex,
    TConsumer consume)
{
    YT_VERIFY(startIndex <= endIndex);

    auto runIndex = TranslateRleStartIndex(rleIndexes, startIndex);
    for (auto index = startIndex; index < endIndex; ++runIndex) {
        auto runEnd = runIndex + 1 < std::ssize(rleIndexes)
            ? std::min(endIndex, static_cast<i64>(rleIndexes[runIndex + 1]))
            : endIndex;
        consume(dictionaryIndexes[runIndex], runEnd - index);
        index = runEnd;
    }
}

i64 CountTotalStringLengthWithFilterHint(
    TRange<ui32> ytOffsets,
    TRange<ui32> dictionaryIndexes,
    TRange<ui64> rleIndexes,
    ui32 avgLength,
    i64 startIndex,
    i64 endIndex,
    TRange<DB::UInt8> filterHint)
{
    i64 totalStringLength = 0;
    int rowIndex = 0;

    DecodeRawVector<i32>(
            startIndex,
            endIndex,
            dictionaryIndexes,
            rleIndexes,
            [&] (i64 offsetIndex) {
                auto [startOffset, endOffset] = DecodeStringRange(ytOffsets, avgLength, offsetIndex);
                return endOffset - startOffset;
            },
            [&] (i32 length) {
                if (filterHint[rowIndex++]) {
                    totalStringLength += length;
                }
            });

    return totalStringLength;
}

DB::ColumnString::MutablePtr ConvertStringLikeYTColumnToCHColumnImpl(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint)
{
    auto [ytValueColumn, rleIndexes, dictionaryIndexes] = AnalyzeColumnEncoding(ytColumn);

    YT_TLOG_TRACE("Converting string-like column")
        .With("Count", ytColumn.ValueCount)
        .With("Dictionary", static_cast<bool>(dictionaryIndexes))
        .With("Rle", static_cast<bool>(rleIndexes));

    YT_VERIFY(ytValueColumn->Values);
    YT_VERIFY(ytValueColumn->Values->BitWidth == 32);
    YT_VERIFY(ytValueColumn->Values->BaseValue == 0);
    YT_VERIFY(ytValueColumn->Values->ZigZagEncoded);
    YT_VERIFY(ytValueColumn->Strings);
    YT_VERIFY(ytValueColumn->Strings->AvgLength);

    auto ytOffsets = ytValueColumn->GetTypedValues<ui32>();
    const auto* ytChars = ytValueColumn->Strings->Data.Begin();

    auto avgLength = *ytValueColumn->Strings->AvgLength;

    auto chColumn = DB::ColumnString::create();

    // We can get empty column (example: dictionary encoded null column with simple distinct optimization).
    if (ytColumn.ValueCount == 0) {
        return chColumn;
    }

    auto& chOffsets = chColumn->getOffsets();
    chOffsets.resize(ytColumn.ValueCount);
    auto* currentCHOffset = chOffsets.data() - 1;

    auto& chChars = chColumn->getChars();
    ui64 currentCHCharsPosition = 0;
    DB::UInt8* currentCHChar;
    size_t remainingCHCharsCapacity;

    auto initCHCharsCursor = [&] {
        currentCHChar = chChars.data() + currentCHCharsPosition;
        remainingCHCharsCapacity = chChars.size()
            - currentCHCharsPosition;
    };

    auto resizeCHChars = [&] (i64 size) {
        chChars.resize(size);
        initCHCharsCursor();
        YT_TLOG_TRACE("String buffer resized")
            .With("Size", chChars.size());
    };

    auto uncheckedConsumer = [&] (auto pair) {
        auto [str, length] = pair;
        *currentCHOffset++ = currentCHCharsPosition;
        memcpy(currentCHChar, str, length);
        currentCHChar += length;
        *currentCHChar++ = '\x0';
        currentCHCharsPosition += length + 1;
    };

    auto checkedConsumer = [&] (auto pair) {
        auto [str, length] = pair;
        if (remainingCHCharsCapacity <= static_cast<size_t>(length)) [[unlikely]] {
            resizeCHChars(
                std::max(chChars.size() * 2, chChars.size() + (static_cast<size_t>(length) + 1)));
        }
        uncheckedConsumer(pair);
        remainingCHCharsCapacity -= (length + 1);
    };

    auto estimateAndResizeCHChars = [&] {
        resizeCHChars(
            // +1 is due to zero-terminated strings, *2 is to reduce the number of reallocations
            (avgLength + 1) * ytColumn.ValueCount * 2 +
            // some additive footprint
            1_KB);
    };

    if (filterHint) {
        resizeCHChars(
            CountTotalStringLengthWithFilterHint(
                ytOffsets,
                dictionaryIndexes,
                rleIndexes,
                avgLength,
                ytColumn.StartIndex,
                ytColumn.StartIndex + ytColumn.ValueCount,
                filterHint) +
            ytColumn.ValueCount);

        int rowIndex = 0;
        DecodeRawVector<std::pair<const char*, i32>>(
            ytColumn.StartIndex,
            ytColumn.StartIndex + ytColumn.ValueCount,
            dictionaryIndexes,
            rleIndexes,
            [&] (i64 index) {
                    auto [startOffset, endOffset] = DecodeStringRange(ytOffsets, avgLength, index);
                    return std::pair(ytChars + startOffset, endOffset - startOffset);
                },
            [&] (auto pair) {
                if (filterHint[rowIndex++]) {
                    uncheckedConsumer(pair);
                } else {
                    uncheckedConsumer(std::pair{pair.first, 0});
                }
            });
    } else if (dictionaryIndexes) {
        // Check for small dictionary case: at least #SmallDictionaryFactor
        // occurrences of dictionary entries on average.
        constexpr int SmallDictionaryFactor = 3;
        if (static_cast<i64>(ytOffsets.Size()) * SmallDictionaryFactor < ytColumn.ValueCount) {
            YT_TLOG_TRACE("Converting string column with small dictionary")
                .With("Count", ytColumn.ValueCount)
                .With("DictionarySize", ytOffsets.size())
                .With("Rle", static_cast<bool>(rleIndexes));

            // Let's decode string offsets and lengths.
            std::vector<const char*> ytStrings(ytOffsets.size());
            std::vector<i32> ytStringLengths(ytOffsets.size());
            DecodeStringPointersAndLengths(
                ytOffsets,
                avgLength,
                ytValueColumn->Strings->Data,
                TMutableRange(ytStrings),
                TMutableRange(ytStringLengths));

            auto stringsFetcher = [&] (i64 index) {
                return std::pair(ytStrings[index], ytStringLengths[index]);
            };

            if (rleIndexes) {
                auto visitRuns = [&] (auto consume) {
                    VisitRleDictionaryRuns(
                        dictionaryIndexes,
                        rleIndexes,
                        ytColumn.StartIndex,
                        ytColumn.StartIndex + ytColumn.ValueCount,
                        consume);
                };

                i64 totalBytes = ytColumn.ValueCount;
                visitRuns([&] (ui32 id, i64 count) {
                    if (id != 0) {
                        totalBytes += count * ytStringLengths[id - 1];
                    }
                });
                resizeCHChars(totalBytes);

                visitRuns([&] (ui32 id, i64 count) {
                    const i64 length = id == 0 ? 0 : ytStringLengths[id - 1];
                    const i64 stride = length + 1;
                    const i64 runBytes = count * stride;
                    if (length == 0) {
                        memset(currentCHChar, 0, runBytes);
                    } else {
                        memcpy(currentCHChar, ytStrings[id - 1], length);
                        currentCHChar[length] = 0;
                        for (i64 filled = stride; filled < runBytes; ) {
                            auto bytes = std::min(filled, runBytes - filled);
                            memcpy(currentCHChar + filled, currentCHChar, bytes);
                            filled += bytes;
                        }
                    }

                    for (i64 row = 0; row < count; ++row) {
                        currentCHOffset[row] = currentCHCharsPosition + row * stride;
                    }

                    currentCHOffset += count;
                    currentCHChar += runBytes;
                    currentCHCharsPosition += runBytes;
                });
            } else {
                estimateAndResizeCHChars();

                DecodeRawVector<std::pair<const char*, i32>>(
                    ytColumn.StartIndex,
                    ytColumn.StartIndex + ytColumn.ValueCount,
                    dictionaryIndexes,
                    rleIndexes,
                    stringsFetcher,
                    checkedConsumer);
            }
        } else {
            // Large dictionary (or, more likely, small read range): will decode each
            // dictionary reference separately.
            YT_TLOG_TRACE("Converting string column with large dictionary")
                .With("Count", ytColumn.ValueCount)
                .With("DictionarySize", ytOffsets.size())
                .With("Rle", static_cast<bool>(rleIndexes));

            estimateAndResizeCHChars();

            DecodeRawVector<std::pair<const char*, i32>>(
                ytColumn.StartIndex,
                ytColumn.StartIndex + ytColumn.ValueCount,
                dictionaryIndexes,
                rleIndexes,
                [&] (i64 index) {
                    auto [startOffset, endOffset] = DecodeStringRange(ytOffsets, avgLength, index);
                    return std::pair(ytChars + startOffset, endOffset - startOffset);
                },
                checkedConsumer);
        }
    } else {
        YT_TLOG_TRACE("Converting string column without dictionary")
            .With("Count", ytColumn.ValueCount)
            .With("Rle", static_cast<bool>(rleIndexes));

        estimateAndResizeCHChars();

        // No dictionary encoding (but possibly RLE); we still avoid expensive multiplication on
        // each access by maintaining #avgLengthTimesIndex.
        i64 avgLengthTimesIndex = ytValueColumn->StartIndex * avgLength;
        i64 currentOffset = DecodeStringOffset(ytOffsets, avgLength, ytValueColumn->StartIndex);;
        DecodeRawVector<std::pair<const char*, i32>>(
            ytColumn.StartIndex,
            ytColumn.StartIndex + ytColumn.ValueCount,
            {},
            rleIndexes,
            [&] (i64 index) {
                auto startOffset = currentOffset;
                avgLengthTimesIndex += avgLength;
                auto endOffset = avgLengthTimesIndex + ZigZagDecode64(ytOffsets[index]);
                i32 length = endOffset - startOffset;
                currentOffset = endOffset;
                return std::pair(ytChars + startOffset, length);
            },
            checkedConsumer);
    }

    // Put the final offset.
    *currentCHOffset++ = currentCHCharsPosition;
    YT_VERIFY(currentCHOffset == chOffsets.end());

    // Trim chars.
    chChars.resize(currentCHCharsPosition);

    return chColumn;
}

template <bool isPlainType, ESimpleLogicalValueType LogicalType, class TColumn, class... Args>
auto ConvertTzYTColumnToCHColumnImpl(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    Args&&... args)
{
    if (ytColumn.Type &&
        ytColumn.Type->GetMetatype() == ELogicalMetatype::Simple &&
        ytColumn.Type->AsSimpleTypeRef().GetElement() == ESimpleLogicalValueType::Null)
    {
        auto chPlainColumn = TColumn::create(0, std::forward<Args>(args)...);
        chPlainColumn->insertManyDefaults(ytColumn.ValueCount);
        if constexpr (isPlainType) {
            return chPlainColumn;
        } else {
            auto chTzColumn = DB::ColumnVector<DB::UInt16>::create(ytColumn.ValueCount, 0);
            return std::pair<DB::MutableColumnPtr, DB::MutableColumnPtr>(std::move(chPlainColumn), std::move(chTzColumn));
        }
    }

    auto [ytValueColumn, rleIndexes, dictionaryIndexes] = AnalyzeColumnEncoding(ytColumn);

    YT_TLOG_TRACE("Converting tz column")
        .With("Count", ytColumn.ValueCount)
        .With("Dictionary", static_cast<bool>(dictionaryIndexes))
        .With("Rle", static_cast<bool>(rleIndexes));

    YT_VERIFY(ytValueColumn->Values);
    YT_VERIFY(ytValueColumn->Values->BitWidth == 32);
    YT_VERIFY(ytValueColumn->Values->BaseValue == 0);
    YT_VERIFY(ytValueColumn->Values->ZigZagEncoded);
    YT_VERIFY(ytValueColumn->Strings);
    YT_VERIFY(ytValueColumn->Strings->AvgLength);

    auto ytOffsets = ytValueColumn->GetTypedValues<ui32>();
    const auto* ytChars = ytValueColumn->Strings->Data.Begin();

    YT_VERIFY(ytValueColumn->Strings->AvgLength);
    auto avgLength = *ytValueColumn->Strings->AvgLength;

    auto chPlainColumn = TColumn::create(ytColumn.ValueCount, std::forward<Args>(args)...);
    auto* currentPlainOutput = chPlainColumn->getData().data();
    DB::ColumnVector<DB::UInt16>::MutablePtr chTzColumn;
    DB::UInt16* currentTzOutput = nullptr;

    if constexpr (!isPlainType) {
        chTzColumn = DB::ColumnVector<DB::UInt16>::create(ytColumn.ValueCount);
        currentTzOutput = chTzColumn->getData().data();
    }

    using TDateInt = TTzIntegerType<LogicalType>;
    using TFetcherReturnType = std::conditional_t<isPlainType, TDateInt, TTZItem<TDateInt>>;
    auto nullBitmap = GetNullBitmap(*ytValueColumn);

    auto decode = [&] <bool CheckFilterHint, bool CheckNullBitmap> {
        i64 rowIndex = 0;
        auto fetcher = [&] (i64 index) -> TFetcherReturnType {
            if constexpr (CheckFilterHint) {
                if (!filterHint[rowIndex]) {
                    return {};
                }
            }
            if constexpr (CheckNullBitmap) {
                if (GetBit(nullBitmap, index)) {
                    return {};
                }
            }

            auto [startOffset, endOffset] = DecodeStringRange(ytOffsets, avgLength, index);
            auto value = std::string_view(ytChars + startOffset, endOffset - startOffset);
            if constexpr (isPlainType) {
                return GetTimestampFromTzString<LogicalType>(value);
            } else {
                return NTzTypes::ParseTzValue<TDateInt>(value);
            }
        };

        auto consumer = [&] (TFetcherReturnType value) {
            if constexpr (isPlainType) {
                *currentPlainOutput++ = value;
            } else {
                *currentPlainOutput++ = std::get<0>(value);
                *currentTzOutput++ = std::get<1>(value);
            }
            if constexpr (CheckFilterHint) {
                ++rowIndex;
            }
        };

        DecodeRawVector<TFetcherReturnType>(
            ytColumn.StartIndex,
            ytColumn.StartIndex + ytColumn.ValueCount,
            dictionaryIndexes,
            rleIndexes,
            fetcher,
            consumer);
    };

    // For RLE input, DecodeRawVector calls the fetcher once per run and passes the result to the consumer
    // for every row in that run. If the hint is [0, 1] for a two-row run, checking only the first row would
    // return a default value for both rows, including the selected one. This is why we carefully decide what checks
    // to perform depending on what we have.
    bool checkFilterHint = filterHint && !rleIndexes;
    if (checkFilterHint && nullBitmap) {
        decode.template operator()<true, true>();
    } else if (checkFilterHint) {
        decode.template operator()<true, false>();
    } else if (nullBitmap) {
        decode.template operator()<false, true>();
    } else {
        decode.template operator()<false, false>();
    }

    if constexpr (isPlainType) {
        return chPlainColumn;
    } else {
        return std::pair<DB::MutableColumnPtr, DB::MutableColumnPtr>(std::move(chPlainColumn), std::move(chTzColumn));
    }
}

template <bool isPlainType>
using TTzColumnConvertedType = std::conditional_t<
    isPlainType,
    DB::MutableColumnPtr,
    std::pair<DB::MutableColumnPtr, DB::MutableColumnPtr>
>;

template <bool isPlainType>
TTzColumnConvertedType<isPlainType> ConvertTzYTColumnToCHColumn(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    NTableClient::ESimpleLogicalValueType type)
{
    switch(type) {
        #define XX(ytType, columnType, ...) \
                case ESimpleLogicalValueType::ytType: { \
                    return ConvertTzYTColumnToCHColumnImpl<isPlainType, ESimpleLogicalValueType::ytType, columnType>(__VA_ARGS__); \
                }
        #define XX_ARGS ytColumn, filterHint
        #define XX_VECTOR_COLUMN(ytType, chType) XX(ytType, DB::ColumnVector<chType>, XX_ARGS)
        #define XX_DECIMAL_COLUMN(ytType, decimalScale) XX(ytType, DB::ColumnDecimal<DB::DateTime64>, XX_ARGS, decimalScale)

        XX_VECTOR_COLUMN(TzDate,     UInt16)
        XX_VECTOR_COLUMN(TzDate32,   Int32)
        XX_VECTOR_COLUMN(TzDatetime, UInt32)

        XX_DECIMAL_COLUMN(TzDatetime64,  0)
        XX_DECIMAL_COLUMN(TzTimestamp,   6)
        XX_DECIMAL_COLUMN(TzTimestamp64, 6)

        #undef XX
        #undef XX_ARGS
        #undef XX_VECTOR_COLUMN
        #undef XX_DECIMAL_COLUMN

        default:
            YT_ABORT();
    }
}

DB::MutableColumnUniquePtr ConvertStringLikeYtColumnDictionaryToChColumnUniqueImpl(
    const std::vector<const char*>& ytStrings,
    const std::vector<i32>& ytStringLengths,
    const std::vector<ui32>& dictionaryIndexes,
    const DB::DataTypePtr& dictionaryType)
{
    // Additional byte for zero in the end of every string.
    // Default and null elements are accounted in dictionaryIndexes as zero values.
    auto dictionaryByteSize = std::accumulate(
        dictionaryIndexes.begin(),
        dictionaryIndexes.end(),
        0,
        [&] (auto sum, auto index) {
            return sum + (index > 0 ? ytStringLengths[index - 1] : 0) + 1;
        });

    auto chColumn = DB::ColumnString::create();
    auto& chOffsets = chColumn->getOffsets();
    chOffsets.resize(dictionaryIndexes.size());
    auto* currentCHOffset = chOffsets.data() - 1;

    auto& chChars = chColumn->getChars();
    chChars.resize(dictionaryByteSize);
    ui64 currentCHCharsPosition = 0;
    auto* currentCHChar = chChars.data();

    auto uncheckedConsumer = [&] (const char* str, i32 length) {
        *currentCHOffset++ = currentCHCharsPosition;
        memcpy(currentCHChar, str, length);
        currentCHChar += length;
        *currentCHChar++ = '\x0';
        currentCHCharsPosition += length + 1;
    };

    for (auto dictionaryIndex : dictionaryIndexes) {
        if (dictionaryIndex == 0) {
            uncheckedConsumer(nullptr, 0);
        } else {
            uncheckedConsumer(ytStrings[dictionaryIndex - 1], ytStringLengths[dictionaryIndex - 1]);
        }
    }

    // Put the final offset.
    *currentCHOffset++ = currentCHCharsPosition;
    YT_VERIFY(currentCHOffset == chOffsets.end());

    // Trim chars.
    chChars.resize(currentCHCharsPosition);

    return DB::DataTypeLowCardinality::createColumnUnique(*dictionaryType, std::move(chColumn));
}

DB::MutableColumnPtr ConvertStringLikeYtColumnToLowCardinalityChColumnImpl(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    bool isNullable)
{
    size_t specialValueCount = isNullable ? 2 : 1;

    DB::DataTypePtr dictionaryType = std::make_shared<DB::DataTypeString>();
    if (isNullable) {
        dictionaryType = std::make_shared<DB::DataTypeNullable>(dictionaryType);
    }

    auto [ytValueColumn, rleIndexes, dictionaryIndexes] = AnalyzeColumnEncoding(ytColumn);

    YT_TLOG_TRACE("Converting string-like column to LowCardinality")
        .With("Count", ytColumn.ValueCount)
        .With("Dictionary", static_cast<bool>(dictionaryIndexes))
        .With("Rle", static_cast<bool>(rleIndexes))
        .With("IsNullable", isNullable);

    YT_VERIFY(ytValueColumn->Values);
    YT_VERIFY(ytValueColumn->Values->BitWidth == 32);
    YT_VERIFY(ytValueColumn->Values->BaseValue == 0);
    YT_VERIFY(ytValueColumn->Values->ZigZagEncoded);
    YT_VERIFY(ytValueColumn->Strings);
    YT_VERIFY(ytValueColumn->Strings->AvgLength);

    auto avgLength = *ytValueColumn->Strings->AvgLength;
    auto ytOffsets = ytValueColumn->GetTypedValues<ui32>();
    const auto* ytChars = ytValueColumn->Strings->Data.Begin();

    DB::MutableColumnUniquePtr dictionaryColumn;

    auto indexColumn = DB::ColumnVector<ui32>::create(ytColumn.ValueCount);
    auto* currentIndexOutput = indexColumn->getData().data();

    auto* currentHintByte = filterHint ? filterHint.begin() : nullptr;

    if (dictionaryIndexes) {
        std::vector<const char*> ytStrings(ytOffsets.size());
        std::vector<i32> ytStringLengths(ytOffsets.size());
        DecodeStringPointersAndLengths(
            ytOffsets,
            avgLength,
            ytValueColumn->Strings->Data,
            TMutableRange(ytStrings),
            TMutableRange(ytStringLengths));

        std::vector<ui32> requiredIds;
        requiredIds.reserve(requiredIds.size() + specialValueCount);
        requiredIds.resize(specialValueCount, 0);

        THashMap<ui32, ui32> idMapping;
        // Map indexes of special values in Yt dictionary to corresponding indexes in Ch dictionary.
        idMapping[0] = 0;
        if (auto it = std::find(ytStringLengths.begin(), ytStringLengths.end(), 0); it != ytStringLengths.end()) {
            auto zeroDictIndex = std::distance(ytStringLengths.begin(), it) + 1;
            idMapping[zeroDictIndex] = specialValueCount - 1;
        }

        // Decode full indexes column and collect all required dictionary indexes.
        DecodeRawVector<ui32>(
            ytColumn.StartIndex,
            ytColumn.StartIndex + ytColumn.ValueCount,
            dictionaryIndexes,
            rleIndexes,
            [&] (auto dictionaryIndex) {
                return dictionaryIndex + 1;
            },
            [&] (auto dictionaryIndex) {
                if (currentHintByte && !*currentHintByte++) {
                    *currentIndexOutput++ = 0;
                    return;
                }

                auto [it, inserted] = idMapping.emplace(dictionaryIndex, requiredIds.size());
                if (inserted) {
                    requiredIds.push_back(dictionaryIndex);
                }
                *currentIndexOutput++ = it->second;
            });

        dictionaryColumn = ConvertStringLikeYtColumnDictionaryToChColumnUniqueImpl(
            ytStrings,
            ytStringLengths,
            requiredIds,
            dictionaryType);
    } else {
        dictionaryColumn = DB::DataTypeLowCardinality::createColumnUnique(*dictionaryType);

        auto nullBitmap = GetNullBitmap(*ytValueColumn);
        DecodeRawVector<std::pair<const char*, i32>>(
            ytColumn.StartIndex,
            ytColumn.StartIndex + ytColumn.ValueCount,
            dictionaryIndexes,
            rleIndexes,
            [&] (i64 index) {
                if (nullBitmap && GetBit(nullBitmap, index)) {
                    return std::make_pair((const char*)nullptr, 0l);
                }

                auto [startOffset, endOffset] = DecodeStringRange(ytOffsets, avgLength, index);
                return std::make_pair(ytChars + startOffset, endOffset - startOffset);
            },
            [&] (auto pair) {
                if (pair.first == nullptr || (currentHintByte && !*currentHintByte++)) {
                    *currentIndexOutput++ = 0;
                } else {
                    *currentIndexOutput++ = dictionaryColumn->uniqueInsertData(pair.first, pair.second);
                }
            });
    }

    return DB::ColumnLowCardinality::create(
        std::move(dictionaryColumn),
        DB::MutableColumnPtr(std::move(indexColumn)),
        /*is_shared*/ false);
}

template <class TValue, class TFetcher>
void VisitNullableYTColumnValues(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<ui64> rleIndexes,
    TRange<ui32> dictionaryIndexes,
    TRange<DB::UInt8> filterHint,
    TFetcher fetcher,
    TFunctionRef<void(std::optional<TValue>)> visitor)
{
    if (dictionaryIndexes) {
        const auto& encodedColumn = ytColumn.Rle ? *ytColumn.Rle->ValueColumn : ytColumn;
        YT_VERIFY(encodedColumn.Dictionary->ZeroMeansNull);
    }

    auto nullBitmap = dictionaryIndexes ? TRef() : GetNullBitmap(ytColumn);
    i64 rowIndex = 0;
    DecodeRawVector<std::optional<TValue>>(
        ytColumn.StartIndex,
        ytColumn.StartIndex + ytColumn.ValueCount,
        dictionaryIndexes,
        rleIndexes,
        [&] (i64 index) -> std::optional<TValue> {
            if (nullBitmap && GetBit(nullBitmap, index)) {
                return std::nullopt;
            }
            return fetcher(index);
        },
        [&] (std::optional<TValue> value) {
            visitor(filterHint && !filterHint[rowIndex] ? std::nullopt : value);
            ++rowIndex;
        });
}

template <class TValue, class TStoredValue = TValue>
void VisitNullableFloatingPointYTColumnValues(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    TFunctionRef<void(std::optional<TValue>)> visitor)
{
    YT_VERIFY(!ytColumn.Rle && !ytColumn.Dictionary);
    auto values = ytColumn.GetTypedValues<TStoredValue>();
    VisitNullableYTColumnValues<TValue>(
        ytColumn,
        /*rleIndexes*/ {},
        /*dictionaryIndexes*/ {},
        filterHint,
        [&] (i64 index) {
            return static_cast<TValue>(values[index]);
        },
        visitor);
}

} // namespace

void VisitNullableIntegerYTColumnValues(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    TFunctionRef<void(std::optional<ui64>)> visitor)
{
    auto [ytValueColumn, rleIndexes, dictionaryIndexes] = AnalyzeColumnEncoding(ytColumn);
    auto values = ytValueColumn->GetTypedValues<ui64>();
    auto baseValue = ytValueColumn->Values->BaseValue;
    auto zigZagEncoded = ytValueColumn->Values->ZigZagEncoded;

    VisitNullableYTColumnValues<ui64>(
        ytColumn,
        rleIndexes,
        dictionaryIndexes,
        filterHint,
        [&] (i64 index) {
            return DecodeIntegerValue<ui64>(values[index], baseValue, zigZagEncoded);
        },
        visitor);
}

void VisitNullableStringLikeYTColumnValues(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    TFunctionRef<void(std::optional<TStringBuf>)> visitor)
{
    auto [ytValueColumn, rleIndexes, dictionaryIndexes] = AnalyzeColumnEncoding(ytColumn);
    YT_VERIFY(ytValueColumn->Values);
    YT_VERIFY(ytValueColumn->Values->BaseValue == 0);
    YT_VERIFY(ytValueColumn->Values->ZigZagEncoded);
    YT_VERIFY(ytValueColumn->Strings && ytValueColumn->Strings->AvgLength);

    auto offsets = ytValueColumn->GetTypedValues<ui32>();
    const auto* data = ytValueColumn->Strings->Data.Begin();
    auto avgLength = *ytValueColumn->Strings->AvgLength;

    VisitNullableYTColumnValues<TStringBuf>(
        ytColumn,
        rleIndexes,
        dictionaryIndexes,
        filterHint,
        [&] (i64 index) {
            auto [begin, end] = DecodeStringRange(offsets, avgLength, index);
            return begin == end ? TStringBuf() : TStringBuf(data + begin, end - begin);
        },
        visitor);
}

void VisitNullableBooleanYTColumnValues(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    TFunctionRef<void(std::optional<bool>)> visitor)
{
    auto values = ytColumn.GetBitmapValues();
    VisitNullableYTColumnValues<bool>(
        ytColumn,
        /*rleIndexes*/ {},
        /*dictionaryIndexes*/ {},
        filterHint,
        [&] (i64 index) {
            return GetBit(values, index);
        },
        visitor);
}

void VisitNullableFloatYTColumnValues(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    TFunctionRef<void(std::optional<float>)> visitor)
{
    VisitNullableFloatingPointYTColumnValues<float>(ytColumn, filterHint, visitor);
}

void VisitNullableDoubleYTColumnValues(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    TFunctionRef<void(std::optional<double>)> visitor)
{
    if (ytColumn.Values->BitWidth == sizeof(float) * 8) {
        VisitNullableFloatingPointYTColumnValues<double, float>(ytColumn, filterHint, visitor);
    } else {
        VisitNullableFloatingPointYTColumnValues<double>(ytColumn, filterHint, visitor);
    }
}

DB::MutableColumnPtr ConvertDoubleYTColumnToCHColumn(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn)
{
    YT_TLOG_TRACE("Converting double column")
        .With("Count", ytColumn.ValueCount);

    return ConvertFloatingPointYTColumnToCHColumn<double>(ytColumn);
}

DB::MutableColumnPtr ConvertFloatYTColumnToCHColumn(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn)
{
    YT_TLOG_TRACE("Converting float column")
        .With("Count", ytColumn.ValueCount);

    return ConvertFloatingPointYTColumnToCHColumn<float>(ytColumn);
}

DB::ColumnString::MutablePtr ConvertStringLikeYTColumnToCHColumn(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint)
{
    return ConvertStringLikeYTColumnToCHColumnImpl(ytColumn, filterHint);
}

DB::MutableColumnPtr ConvertStringLikeYTColumnToLowCardinalityCHColumn(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    bool isNullable)
{
    return ConvertStringLikeYtColumnToLowCardinalityChColumnImpl(ytColumn, filterHint, isNullable);
}

DB::MutableColumnPtr ConvertBooleanYTColumnToCHColumn(const IUnversionedColumnarRowBatch::TColumn& ytColumn)
{
    YT_TLOG_TRACE("Converting boolean column")
        .With("Count", ytColumn.ValueCount);

    auto chColumn = DB::ColumnUInt8::create(ytColumn.ValueCount);

    DecodeBytemapFromBitmap(
        ytColumn.GetBitmapValues(),
        ytColumn.StartIndex,
        ytColumn.StartIndex + ytColumn.ValueCount,
        TMutableRange(chColumn->getData().data(), ytColumn.ValueCount));

    return chColumn;
}

DB::MutableColumnPtr ConvertNullYTColumnToCHColumn(const IUnversionedColumnarRowBatch::TColumn& ytColumn)
{
    YT_TLOG_TRACE("Converting null column")
        .With("Count", ytColumn.ValueCount);

    auto chColumn = DB::ColumnNothing::create(ytColumn.ValueCount);

    return chColumn;
}

DB::ColumnUInt8::MutablePtr BuildNullBytemapForCHColumn(const IUnversionedColumnarRowBatch::TColumn& ytColumn)
{
    auto chColumn = DB::ColumnUInt8::create(ytColumn.ValueCount);

    auto nullBytemap = TMutableRange(chColumn->getData().data(), ytColumn.ValueCount);

    auto [ytValueColumn, rleIndexes, dictionaryIndexes] = AnalyzeColumnEncoding(ytColumn);

    YT_TLOG_TRACE("Building null bytemap")
        .With("ValueCount", ytColumn.ValueCount)
        .With("Rle", static_cast<bool>(rleIndexes))
        .With("Dictionary", static_cast<bool>(dictionaryIndexes))
        .With("NullBitmap", static_cast<bool>(ytColumn.NullBitmap))
        .With("Values", static_cast<bool>(ytColumn.Values));

    if (rleIndexes && dictionaryIndexes) {
        BuildNullBytemapFromRleDictionaryIndexesWithZeroNull(
            dictionaryIndexes,
            rleIndexes,
            ytColumn.StartIndex,
            ytColumn.StartIndex + ytColumn.ValueCount,
            nullBytemap);
    } else if (rleIndexes && !dictionaryIndexes) {
        YT_VERIFY(ytValueColumn->NullBitmap);
        BuildNullBytemapFromRleNullBitmap(
            ytValueColumn->NullBitmap->Data,
            rleIndexes,
            ytColumn.StartIndex,
            ytColumn.StartIndex + ytColumn.ValueCount,
            nullBytemap);
    } else if (!rleIndexes && dictionaryIndexes) {
        BuildNullBytemapFromDictionaryIndexesWithZeroNull(
            dictionaryIndexes.Slice(ytColumn.StartIndex, ytColumn.StartIndex + ytColumn.ValueCount),
            nullBytemap);
    } else if (!ytColumn.NullBitmap) {
        // Refer to a comment around IUnversionedColumnarRowBatch::TColumn::NullBitmap.
        if (ytColumn.Values) {
            ::memset(nullBytemap.begin(), 0, nullBytemap.size());
        } else {
            ::memset(nullBytemap.begin(), 1, nullBytemap.size());
        }
    } else {
        YT_VERIFY(ytColumn.NullBitmap);
        DecodeBytemapFromBitmap(
            ytColumn.NullBitmap->Data,
            ytColumn.StartIndex,
            ytColumn.StartIndex + ytColumn.ValueCount,
            nullBytemap);
    }

    return chColumn;
}

DB::MutableColumnPtr ConvertIntegerYTColumnToCHColumn(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    ESimpleLogicalValueType type)
{
    auto [ytValueColumn, rleIndexes, dictionaryIndexes] = AnalyzeColumnEncoding(ytColumn);
    TRef nullBitmap = GetNullBitmap(ytColumn);

    YT_TLOG_TRACE("Converting integer column")
        .With("Count", ytColumn.ValueCount)
        .With("Rle", static_cast<bool>(rleIndexes))
        .With("Dictionary", static_cast<bool>(dictionaryIndexes));

    switch (type) {
        #define XX(ytType, columnType, ...) \
            case ESimpleLogicalValueType::ytType: { \
                return ConvertIntegerYTColumnToCHColumnImpl<columnType>(__VA_ARGS__); \
            }
        #define XX_ARGS ytColumn, *ytValueColumn, dictionaryIndexes, rleIndexes, nullBitmap
        #define XX_VECTOR_COLUMN(ytType, chType) XX(ytType, DB::ColumnVector<chType>, XX_ARGS)
        #define XX_DATETIME_COLUMN(ytType, decimalScale) XX(ytType, DB::ColumnDecimal<DB::DateTime64>, XX_ARGS, decimalScale)

        XX_VECTOR_COLUMN(Int8,        Int8)
        XX_VECTOR_COLUMN(Int16,       Int16)
        XX_VECTOR_COLUMN(Int32,       Int32)
        XX_VECTOR_COLUMN(Int64,       Int64)

        XX_VECTOR_COLUMN(Uint8,       UInt8)
        XX_VECTOR_COLUMN(Uint16,      UInt16)
        XX_VECTOR_COLUMN(Uint32,      UInt32)
        XX_VECTOR_COLUMN(Uint64,      UInt64)

        XX_VECTOR_COLUMN(Date,        UInt16)
        XX_VECTOR_COLUMN(Date32,      Int32)
        XX_VECTOR_COLUMN(Datetime,    UInt32)
        XX_VECTOR_COLUMN(Interval,    Int64)
        XX_VECTOR_COLUMN(Interval64,  Int64)

        XX_DATETIME_COLUMN(Datetime64, 0)
        XX_DATETIME_COLUMN(Timestamp, 6)
        XX_DATETIME_COLUMN(Timestamp64, 6)

        #undef XX
        #undef XX_ARGS
        #undef XX_VECTOR_COLUMN
        #undef XX_DATETIME_COLUMN

        default:
            YT_ABORT();
    }
}

DB::MutableColumnPtr ConvertTzYTColumnToCHPlainColumn(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    NTableClient::ESimpleLogicalValueType type)
{
    return ConvertTzYTColumnToCHColumn</* isPlainType */ true>(ytColumn, filterHint, type);
}

std::pair<DB::MutableColumnPtr, DB::MutableColumnPtr> ConvertTzYTColumnToCHTupleColumn(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    TRange<DB::UInt8> filterHint,
    NTableClient::ESimpleLogicalValueType type)
{
    return ConvertTzYTColumnToCHColumn</*isPlainType*/ false>(ytColumn, filterHint, type);
}

DB::MutableColumnPtr ConvertIntegerYTColumnToLowCardinalityCHColumn(
    const IUnversionedColumnarRowBatch::TColumn& ytColumn,
    ESimpleLogicalValueType type,
    bool insideOptional)
{
    auto [ytValueColumn, rleIndexes, dictionaryIndexes] = AnalyzeColumnEncoding(ytColumn);

    YT_TLOG_TRACE("Converting integer column")
        .With("Count", ytColumn.ValueCount)
        .With("Rle", static_cast<bool>(rleIndexes))
        .With("Dictionary", static_cast<bool>(dictionaryIndexes));

    switch (type) {
        #define XX(ytType, chType, ...) \
            case ESimpleLogicalValueType::ytType: { \
                return ConvertIntegerYTColumnToLowCardinalityCHColumnImpl<chType>(ytColumn, *ytValueColumn, dictionaryIndexes, rleIndexes, insideOptional); \
            }

        XX(Int8,        Int8)
        XX(Int16,       Int16)
        XX(Int32,       Int32)
        XX(Int64,       Int64)

        XX(Uint8,       UInt8)
        XX(Uint16,      UInt16)
        XX(Uint32,      UInt32)
        XX(Uint64,      UInt64)

        XX(Date,        UInt16)
        XX(Date32,      Int32)
        XX(Datetime,    UInt32)
        XX(Interval,    Int64)
        XX(Interval64,  Int64)

        #undef XX

        default:
            YT_ABORT();
    }
}

DB::ColumnString::MutablePtr ConvertCHColumnToAny(
    const DB::IColumn& column,
    ESimpleLogicalValueType type,
    EExtendedYsonFormat ysonFormat)
{
    switch (ysonFormat) {
        #define XX(format) \
            case EExtendedYsonFormat::format: \
                return ConvertCHColumnToAnyImpl<EExtendedYsonFormat::format>(column, type);

        XX(Binary)
        XX(Text)
        XX(Pretty)
        XX(UnescapedText)
        XX(UnescapedPretty)

        #undef XX
    }

    YT_ABORT();
}

void ReduceFilterToDistinct(
    DB::IColumn::Filter* filter,
    const IUnversionedColumnarRowBatch::TColumn& ytColumn)
{
    auto [ytValueColumn, rleIndexes, dictionaryIndexes] = AnalyzeColumnEncoding(ytColumn);

    if ((dictionaryIndexes.empty() && rleIndexes.empty()) || filter->empty()) {
        return;
    }

    DB::IColumn::Filter newFilter;
    newFilter.resize_fill(ytValueColumn->ValueCount + 1);

    int rowIndex = 0;
    YT_VERIFY(ytColumn.StartIndex == 0);
    bool hasNull = false;
    auto dict = ytColumn.Rle ? ytColumn.Rle->ValueColumn->Dictionary : ytColumn.Dictionary;
    bool zeroMeansNull = (dict && dict->ZeroMeansNull);
    DecodeRawVector<i64>(
        ytColumn.StartIndex,
        ytColumn.StartIndex + ytColumn.ValueCount,
        dictionaryIndexes,
        rleIndexes,
        [&] (i64 index) {
            return index + 1;
        },
        [&] (i64 index) {
            hasNull |= (index == 0 && zeroMeansNull);
            if ((*filter)[rowIndex++]) {
                index = (index == 0 && zeroMeansNull) ? newFilter.size() : index;
                newFilter.data()[index - 1] = 1;
            }
        });
    if (!hasNull) {
        newFilter.pop_back();
    }
    *filter = std::move(newFilter);
}

const IUnversionedColumnarRowBatch::TColumn* UnwrapSimpleDistinctColumn(const IUnversionedColumnarRowBatch::TColumn* ytColumn)
{
    if (ytColumn->Rle && ytColumn->StartIndex == 0 ) {
        auto rleIndexes = ytColumn->GetTypedValues<ui64>();
        if (ytColumn->ValueCount > static_cast<i64>(rleIndexes.Back())) {
            ytColumn = ytColumn->Rle->ValueColumn;
        } else {
            return ytColumn;
        }
    }
    if (ytColumn->Dictionary) {
        auto dictionaryIndexes = ytColumn->GetTypedValues<ui32>();
        if (std::ssize(dictionaryIndexes) == ytColumn->ValueCount) {
            ytColumn = ytColumn->Dictionary->ValueColumn;
        }
    }
    return ytColumn;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
