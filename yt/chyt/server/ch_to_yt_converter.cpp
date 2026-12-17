#include "ch_to_yt_converter.h"

#include "config.h"
#include "custom_data_types.h"
#include "helpers.h"
#include "format.h"
#include "columnar_conversion.h"

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/validate_logical_type.h>

#include <yt/yt/library/decimal/decimal.h>
#include <yt/yt/library/tz_types/tz_types.h>

#include <yt/yt/core/yson/pull_parser.h>
#include <yt/yt/core/yson/writer.h>
#include <yt/yt/core/yson/token_writer.h>
#include <yt/yt/core/yson/null_consumer.h>

#include <AggregateFunctions/AggregateFunctionAvg.h>
#include <AggregateFunctions/AggregateFunctionSum.h>
#include <AggregateFunctions/IAggregateFunction.h>

#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnStringHelpers.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Columns/IColumn.h>

#include <Common/DateLUT.h>
#include <Common/formatIPv6.h>

#include <Core/Types.h>

#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>

#include <Functions/FunctionHelpers.h>

#include <IO/WriteBufferFromString.h>

#include <library/cpp/iterator/functools.h>

#include <library/cpp/yt/coding/varint.h>

#include <library/cpp/yt/yson_string/format.h>

#include <util/generic/buffer.h>

#include <util/stream/buffer.h>

#include <memory>

namespace NYT::NClickHouseServer {

using namespace NDecimal;
using namespace NLogging;
using namespace NTableClient;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

// Anonymous namespace prevents ODR violation between CH->YT and YT->CH internal
// implementation classes.
namespace {

////////////////////////////////////////////////////////////////////////////////

// Used only for YT_TLOG_FATAL below.
static const TLogger Logger("CHToYTConverter");

////////////////////////////////////////////////////////////////////////////////

ui64 ConvertDateTime64ToYTTimestamp(i64 value)
{
    if (value < 0) {
        THROW_ERROR_EXCEPTION("Negative value of type \"DateTime64\" is not convertible to YT timestamp");
    } else if (value >= static_cast<i64>(TimestampUpperBound)) {
        THROW_ERROR_EXCEPTION("Value of type \"DateTime64\" is greater than the max value of YT timestamp");
    }

    return value;
}

std::optional<ESimpleLogicalValueType> ExtractSimpleTypeHint(TLogicalTypePtr hint)
{
    if (hint) {
        if (hint->GetMetatype() == ELogicalMetatype::Optional) {
            hint = hint->AsOptionalTypeRef().GetElement();
        }
        if (hint->GetMetatype() == ELogicalMetatype::Simple) {
            return hint->AsSimpleTypeRef().GetElement();
        }
    }

    return std::nullopt;
}

////////////////////////////////////////////////////////////////////////////////

//! Node in the conversion tree-like structure. Child nodes are saved by
//! std::unique_ptr<TConverterBase> in member fields of particular implementations.
class TConverterBase
{
public:
    explicit TConverterBase(const DB::DataTypePtr& dataType)
        : NativeTypeName_(GetNativeTypeName(dataType))
    { }

    //! Setup converter to work with given column.
    virtual void InitColumn(const DB::IColumn* column) = 0;

    //! This method fills given range with all values from given column. Note that it may
    //! fill not all of the unversioned values, e.g. when converting Nullable columns.
    virtual void FillValueRange(TMutableRange<TUnversionedValue> values) = 0;

    virtual bool TryFillCompositeValueRange(TMutableRange<TUnversionedValue> /*values*/, TBuffer* /*buffer*/)
    {
        return false;
    }

    //! This method is used to fill "next" value from this column and pass it to the given
    //! YSON writer. If writer == nullptr, next value is simply ignored (which is useful
    //! when this converter is enclosed in Nullable converter).
    virtual void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) = 0;

    TLogicalTypePtr GetLogicalType(bool annotateWithNativeType) const
    {
        auto logicalType = BuildLogicalType(annotateWithNativeType);
        if (!annotateWithNativeType) {
            return logicalType;
        }
        return TaggedLogicalType(NativeTypeName_, std::move(logicalType));
    }

    virtual ~TConverterBase() = default;

private:
    const std::string NativeTypeName_;

    virtual TLogicalTypePtr BuildLogicalType(bool annotateUnderlyingWithNativeType) const = 0;

    static std::string GetNativeTypeName(const DB::DataTypePtr& dataType)
    {
        if (!dataType->getCustomName()) {
            switch (dataType->getTypeId()) {
                case DB::TypeIndex::Nullable:
                case DB::TypeIndex::Array:
                case DB::TypeIndex::Tuple:
                case DB::TypeIndex::LowCardinality:
                case DB::TypeIndex::Map:
                    return dataType->getFamilyName();
                default:
                    break;
            }
        }

        auto name = dataType->getName();
        if (std::ssize(name) > MaxColumnNameLength) {
            return dataType->getFamilyName();
        }
        return name;
    }
};

using TConverterPtr = std::unique_ptr<TConverterBase>;

////////////////////////////////////////////////////////////////////////////////

template <class TValue>
TUnversionedValue MakeNumericStateValue(TValue value)
{
    if constexpr (std::is_floating_point_v<TValue>) {
        return MakeUnversionedDoubleValue(value);
    } else if constexpr (std::is_signed_v<TValue>) {
        return MakeUnversionedInt64Value(value);
    } else {
        return MakeUnversionedUint64Value(value);
    }
}

////////////////////////////////////////////////////////////////////////////////

template <class TValue, bool IsAvg>
class TNumericAggregateStateConverter
    : public TConverterBase
{
public:
    TNumericAggregateStateConverter(const DB::DataTypePtr& dataType, TLogicalTypePtr logicalType)
        : TConverterBase(dataType)
        , LogicalType_(std::move(logicalType))
    { }

    void InitColumn(const DB::IColumn* column) override
    {
        auto* stateColumn = DB::checkAndGetColumn<DB::ColumnAggregateFunction>(column);
        YT_VERIFY(stateColumn);
        States_ = &stateColumn->getData();
        CurrentValueIndex_ = 0;
    }

    void FillValueRange(TMutableRange<TUnversionedValue> values) override
    {
        if constexpr (IsAvg) {
            YT_ABORT();
        } else {
            for (auto [state, value] : Zip(*States_, values)) {
                value = MakeNumericStateValue(reinterpret_cast<const TState*>(state)->sum);
            }
        }
    }

    bool TryFillCompositeValueRange(TMutableRange<TUnversionedValue> values, TBuffer* buffer) override
    {
        if constexpr (!IsAvg) {
            return false;
        } else {
            // Reserve enough space for the whole column so row pointers stay valid.
            constexpr i64 MaxStateSize = 5 + MaxVarUint64Size + MaxVarInt64Size;
            buffer->Resize(std::ssize(values) * MaxStateSize);
            i64 size = 0;
            for (auto [state, value] : Zip(*States_, values)) {
                auto* begin = buffer->data() + size;
                auto* end = EncodeAvgState(*reinterpret_cast<const TState*>(state), begin);
                value = MakeUnversionedCompositeValue(TStringBuf(begin, end - begin));
                size += end - begin;
            }
            buffer->Resize(size);
            return true;
        }
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        const auto* state = reinterpret_cast<const TState*>((*States_)[CurrentValueIndex_++]);
        if (!writer) {
            return;
        }

        if constexpr (IsAvg) {
            auto count = GetAvgStateCount(*state);
            writer->WriteBeginList();
            UnversionedValueToYson(MakeNumericStateValue(state->numerator), writer);
            writer->WriteItemSeparator();
            writer->WriteBinaryInt64(count);
            writer->WriteEndList();
        } else {
            UnversionedValueToYson(MakeNumericStateValue(state->sum), writer);
        }
    }

private:
    using TState = std::conditional_t<
        IsAvg,
        DB::AvgFraction<TValue, DB::UInt64>,
        DB::AggregateFunctionSumData<TValue>
    >;

    const TLogicalTypePtr LogicalType_;

    const DB::ColumnAggregateFunction::Container* States_ = nullptr;
    i64 CurrentValueIndex_ = 0;

    static i64 GetAvgStateCount(const TState& state)
    {
        if (state.denominator > std::numeric_limits<i64>::max()) {
            THROW_ERROR_EXCEPTION("Average aggregate state count %v exceeds the maximum YT Int64 value",
                state.denominator);
        }
        return state.denominator;
    }

    static char* EncodeAvgState(const TState& state, char* output)
    {
        auto count = GetAvgStateCount(state);
        using namespace NYson::NDetail;
        *output++ = BeginListSymbol;
        if constexpr (std::is_floating_point_v<decltype(state.numerator)>) {
            *output++ = DoubleMarker;
            memcpy(output, &state.numerator, sizeof(state.numerator));
            output += sizeof(state.numerator);
        } else if constexpr (std::is_signed_v<decltype(state.numerator)>) {
            *output++ = Int64Marker;
            output += WriteVarInt64(output, state.numerator);
        } else {
            *output++ = Uint64Marker;
            output += WriteVarUint64(output, state.numerator);
        }
        *output++ = ItemSeparatorSymbol;
        *output++ = Int64Marker;
        output += WriteVarInt64(output, count);
        *output++ = EndListSymbol;
        return output;
    }

    TLogicalTypePtr BuildLogicalType(bool /*annotateUnderlyingWithNativeType*/) const override
    {
        return LogicalType_;
    }
};

////////////////////////////////////////////////////////////////////////////////

//! Value TypeId == Nothing is a special value that corresponds to Bool.
template <DB::TypeIndex TypeId, ESimpleLogicalValueType LogicalType>
class TSimpleValueConverter
    : public TConverterBase
{
public:
    explicit TSimpleValueConverter(DB::DataTypePtr dataType)
        : TConverterBase(dataType)
        , DataType_(std::move(dataType))
    {
        if constexpr (LogicalType == ESimpleLogicalValueType::TzDate ||
            LogicalType == ESimpleLogicalValueType::TzDatetime ||
            LogicalType == ESimpleLogicalValueType::TzDate32 ||
            LogicalType == ESimpleLogicalValueType::TzTimestamp ||
            LogicalType == ESimpleLogicalValueType::TzTimestamp64 ||
            LogicalType == ESimpleLogicalValueType::TzDatetime64)
        {
            if (auto type = typeid_cast<const DB::DataTypeDateTime64*>(DataType_.get()); type && type->hasExplicitTimeZone()) {
                Timezone_ = type->getTimeZone().getTimeZone();
            } else if (auto type = typeid_cast<const DB::DataTypeDateTime*>(DataType_.get()); type && type->hasExplicitTimeZone()) {
                Timezone_ = type->getTimeZone().getTimeZone();
            } else {
                Timezone_ = DateLUT::instance().getTimeZone();
            }
        }
    }

    void InitColumn(const DB::IColumn* column) override
    {
        Column_ = column;
        Data_ = Column_->size() > 0 ? Column_->getDataAt(0).data : nullptr;
        ColumnString_ = DB::checkAndGetColumn<DB::ColumnString>(Column_);
        TzStringHolder_.reserve(Column_->size());

        CurrentValueIndex_ = 0;
    }

    void FillValueRange(TMutableRange<TUnversionedValue> values) override
    {
        YT_VERIFY(values.size() == Column_->size());

        for (int index = 0; index < static_cast<int>(values.size()); ++index) {
            #define XX(typeId, TChType, valueType) \
                if constexpr (TypeId == DB::TypeIndex::typeId) { \
                    auto* typedData = reinterpret_cast<const TChType*>(Data_); \
                    values[index].Type = EValueType::valueType; \
                    values[index].Data.valueType = typedData[index]; \
                } else

            #define TZ_XX(typeId, dateType, TChType, valueType) \
                if constexpr (TypeId == DB::TypeIndex::typeId) { \
                    auto* typedData = reinterpret_cast<const TChType*>(Data_); \
                    if constexpr (LogicalType == ESimpleLogicalValueType::Tz##dateType) { \
                        values[index].Type = EValueType::String; \
                        TzStringHolder_.push_back(NTzTypes::MakeTzString<TTzIntegerType<LogicalType>>(typedData[index], Timezone_)); \
                        values[index].Data.String = TzStringHolder_.back().c_str(); \
                        values[index].Length = TzStringHolder_.back().size(); \
                    } else { \
                        values[index].Type = EValueType::valueType; \
                        values[index].Data.valueType = static_cast<decltype(typedData[index])>(typedData[index]); \
                    } \
                } else

            XX(Int8, DB::Int8, Int64)
            XX(Int16, DB::Int16, Int64)
            XX(Int32, DB::Int32, Int64)
            XX(Int64, DB::Int64, Int64)
            XX(UInt8, DB::UInt8, Uint64)
            XX(UInt16, DB::UInt16, Uint64)
            XX(UInt32, DB::UInt32, Uint64)
            XX(UInt64, DB::UInt64, Uint64)
            XX(Float32, DB::Float32, Double)
            XX(Float64, DB::Float64, Double)
            XX(Interval, DB::Int64, Int64)
            TZ_XX(Date, Date, DB::UInt16, Uint64)
            TZ_XX(Date32, Date32, DB::Int32, Int64)
            TZ_XX(DateTime, Datetime, DB::UInt32, Uint64)
            /*else*/ if constexpr (TypeId == DB::TypeIndex::String) {
                YT_ASSERT(ColumnString_);
                values[index].Type = EValueType::String;
                // Use fully qualified method to prevent virtual call.
                auto stringRef = ColumnString_->DB::ColumnString::getDataAt(index);
                values[index].Data.String = stringRef.data;
                values[index].Length = stringRef.size;
            } else if constexpr (TypeId == DB::TypeIndex::Nothing) {
                // We need to validate UInt8 to be actually boolean.
                auto* typedData = reinterpret_cast<const DB::UInt8*>(Data_);
                values[index].Type = EValueType::Boolean;
                if (typedData[index] > 1) {
                    THROW_ERROR_EXCEPTION("Cannot convert value %v to YT boolean", typedData[index]);
                }
                values[index].Data.Boolean = typedData[index];
            } else if constexpr (TypeId == DB::TypeIndex::DateTime64) {
                auto* typedData = reinterpret_cast<const DB::DateTime64*>(Data_);
                if constexpr (LogicalType == ESimpleLogicalValueType::Timestamp) {
                    values[index].Type = EValueType::Uint64;
                    values[index].Data.Uint64 = ConvertDateTime64ToYTTimestamp(typedData[index]);
                } else if constexpr (LogicalType == ESimpleLogicalValueType::TzTimestamp ||
                    LogicalType == ESimpleLogicalValueType::TzDatetime64 ||
                    LogicalType == ESimpleLogicalValueType::TzTimestamp64)
                {
                    values[index].Type = EValueType::String;
                    if constexpr (LogicalType == ESimpleLogicalValueType::TzTimestamp) {
                        auto val = ConvertDateTime64ToYTTimestamp(typedData[index]);
                        TzStringHolder_.push_back(NTzTypes::MakeTzString<TTzIntegerType<LogicalType>>(val, Timezone_));
                    } else {
                        TzStringHolder_.push_back(NTzTypes::MakeTzString<TTzIntegerType<LogicalType>>(typedData[index], Timezone_));
                    }
                    values[index].Data.String = TzStringHolder_.back().c_str();
                    values[index].Length = TzStringHolder_.back().size();
                } else {
                    values[index].Type = EValueType::Int64;
                    values[index].Data.Int64 = static_cast<i64>(typedData[index]);
                }
            } else {
                THROW_ERROR_EXCEPTION(
                    "Conversion of ClickHouse type %Qv to YT type system is not supported",
                    DataType_->getName());
            }

            #undef XX
            #undef TZ_XX
        }
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        YT_ASSERT(CurrentValueIndex_ < std::ssize(*Column_));

        if (!writer) {
            ++CurrentValueIndex_;
            return;
        }

        #define XX(typeId, TChType, method) \
            if constexpr (TypeId == DB::TypeIndex::typeId) { \
                auto* typedData = reinterpret_cast<const DB::TChType*>(Data_); \
                writer->WriteBinary##method(typedData[CurrentValueIndex_]); \
            } else

        #define TZ_XX(typeId, tzType, TChType, method) \
            if constexpr (TypeId == DB::TypeIndex::typeId) { \
                auto* typedData = reinterpret_cast<const DB::TChType*>(Data_); \
                if constexpr (LogicalType == ESimpleLogicalValueType::Tz##tzType) { \
                    writer->WriteBinaryString(NTzTypes::MakeTzString<TTzIntegerType<LogicalType>>(typedData[CurrentValueIndex_], Timezone_)); \
                } else { \
                    writer->WriteBinary##method(static_cast<decltype(typedData[CurrentValueIndex_])>(typedData[CurrentValueIndex_])); \
                } \
            } else

        XX(Int8, Int8, Int64)
        XX(Int16, Int16, Int64)
        XX(Int32, Int32, Int64)
        XX(Int64, Int64, Int64)
        XX(UInt8, UInt8, Uint64)
        XX(UInt16, UInt16, Uint64)
        XX(UInt32, UInt32, Uint64)
        XX(UInt64, UInt64, Uint64)
        XX(Float32, Float32, Double)
        XX(Float64, Float64, Double)
        XX(Interval, Int64, Int64)
        TZ_XX(Date, Date, UInt16, Uint64)
        TZ_XX(Date32, Date32, Int32, Int64)
        TZ_XX(DateTime, Datetime, UInt32, Uint64)
        /*else*/ if constexpr (TypeId == DB::TypeIndex::String) {
            YT_ASSERT(ColumnString_);
            // Use fully qualified method to prevent virtual call.
            auto stringRef = ColumnString_->DB::ColumnString::getDataAt(CurrentValueIndex_);
            writer->WriteBinaryString(TStringBuf(stringRef.data, stringRef.size));
        } else if constexpr (TypeId == DB::TypeIndex::Nothing) {
            // We need to validate UInt8 to be actually boolean.
            auto* typedData = reinterpret_cast<const DB::UInt8*>(Data_);
            if (typedData[CurrentValueIndex_] > 1) {
                THROW_ERROR_EXCEPTION("Cannot convert value %v to YT boolean", typedData[CurrentValueIndex_]);
            }
            writer->WriteBinaryBoolean(typedData[CurrentValueIndex_]);
        } else if constexpr (TypeId == DB::TypeIndex::DateTime64) {
            auto* typedData = reinterpret_cast<const DB::DateTime64*>(Data_);
            if constexpr (LogicalType == ESimpleLogicalValueType::Timestamp) {
                writer->WriteBinaryUint64(ConvertDateTime64ToYTTimestamp(typedData[CurrentValueIndex_]));
            } else if constexpr (LogicalType == ESimpleLogicalValueType::TzTimestamp ||
                LogicalType == ESimpleLogicalValueType::TzDatetime64 ||
                LogicalType == ESimpleLogicalValueType::TzTimestamp64)
            {
                if constexpr (LogicalType == ESimpleLogicalValueType::TzTimestamp) {
                    auto val = ConvertDateTime64ToYTTimestamp(typedData[CurrentValueIndex_]);
                    writer->WriteBinaryString(NTzTypes::MakeTzString<TTzIntegerType<LogicalType>>(val, Timezone_));
                } else {
                    auto val = typedData[CurrentValueIndex_];
                    writer->WriteBinaryString(NTzTypes::MakeTzString<TTzIntegerType<LogicalType>>(val, Timezone_));
                }
            } else {
                writer->WriteBinaryInt64(static_cast<i64>(typedData[CurrentValueIndex_]));
            }
        } else {
            THROW_ERROR_EXCEPTION(
                "Conversion of ClickHouse type %Qv to YT type system is not supported",
                DataType_->getName());
        }

        ++CurrentValueIndex_;

        #undef XX
        #undef TZ_XX
    }

    TLogicalTypePtr BuildLogicalType(bool /*annotateUnderlyingWithNativeType*/) const override
    {
        return SimpleLogicalType(LogicalType);
    }

private:
    const DB::IColumn* Column_;
    const char* Data_ = nullptr;
    const DB::ColumnString* ColumnString_ = nullptr;
    i64 CurrentValueIndex_ = 0;
    // TzStrings are not stored in ColumnString_ so we need to hold them elsewhere.
    std::vector<std::string> TzStringHolder_;
    DB::DataTypePtr DataType_;
    std::string_view Timezone_;
};

////////////////////////////////////////////////////////////////////////////////

class TMinMaxAggregateStateConverter
    : public TConverterBase
{
public:
    TMinMaxAggregateStateConverter(
        const DB::DataTypePtr& dataType,
        DB::DataTypePtr argumentType,
        TConverterPtr argumentConverter,
        TLogicalTypePtr logicalType)
        : TConverterBase(dataType)
        , Function_(static_cast<const DB::DataTypeAggregateFunction&>(*dataType).getFunction())
        , ArgumentType_(std::move(argumentType))
        , ArgumentConverter_(std::move(argumentConverter))
        , LogicalType_(std::move(logicalType))
        , EmptyState_(dataType->getDefault().safeGet<DB::AggregateFunctionStateData>().data)
    { }

    void InitColumn(const DB::IColumn* column) override
    {
        auto* stateColumn = DB::checkAndGetColumn<DB::ColumnAggregateFunction>(column);
        YT_VERIFY(stateColumn);
        States_ = &stateColumn->getData();
        CurrentValueIndex_ = 0;
        if (!ArgumentConverter_) {
            return;
        }

        ArgumentColumn_ = ArgumentType_->createColumn();
        ArgumentColumn_->reserve(States_->size());
        for (auto state : *States_) {
            Function_->insertResultInto(state, *ArgumentColumn_, /*arena*/ nullptr);
        }
        ArgumentConverter_->InitColumn(ArgumentColumn_.get());
    }

    void FillValueRange(TMutableRange<TUnversionedValue> values) override
    {
        YT_VERIFY(ArgumentConverter_);
        ArgumentConverter_->FillValueRange(values);
        for (i64 index = 0; index < std::ssize(values); ++index) {
            if (IsEmpty(index)) {
                values[index] = MakeUnversionedNullValue();
            }
        }
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        auto index = CurrentValueIndex_++;
        if (writer && (!ArgumentConverter_ || IsEmpty(index))) {
            writer->WriteEntity();
            writer = nullptr;
        }
        if (ArgumentConverter_) {
            ArgumentConverter_->ExtractNextValueYson(writer);
        }
    }

private:
    const DB::AggregateFunctionPtr Function_;
    const DB::DataTypePtr ArgumentType_;
    const TConverterPtr ArgumentConverter_;
    const TLogicalTypePtr LogicalType_;
    const std::string EmptyState_;

    const DB::ColumnAggregateFunction::Container* States_ = nullptr;
    DB::MutableColumnPtr ArgumentColumn_;
    i64 CurrentValueIndex_ = 0;
    DB::WriteBufferFromOwnString StateBuffer_;

    bool IsEmpty(i64 index)
    {
        // Finalization maps empty states to the default value of the argument type.
        if (!ArgumentColumn_->isDefaultAt(index)) {
            return false;
        }

        StateBuffer_.restart();
        Function_->serialize((*States_)[index], StateBuffer_, /*version*/ std::nullopt);
        return StateBuffer_.stringView() == EmptyState_;
    }

    TLogicalTypePtr BuildLogicalType(bool /*annotateUnderlyingWithNativeType*/) const override
    {
        return LogicalType_;
    }
};

////////////////////////////////////////////////////////////////////////////////

template <DB::TypeIndex TypeId, ESimpleLogicalValueType LogicalType, bool isNullable = true>
class TTzTupleConverter
    : public TConverterBase
{
public:
    explicit TTzTupleConverter(DB::DataTypePtr dataType)
        : TConverterBase(dataType)
        , DataType_(std::move(dataType))
    { }

    void InitColumn(const DB::IColumn* column) override
    {
        auto* columnTuple = DB::checkAndGetColumn<DB::ColumnTuple>(column);
        YT_VERIFY(columnTuple);
        YT_VERIFY(columnTuple->getColumns().size() == 2);

        auto* valueColumn = &columnTuple->getColumn(0);
        auto* tzColumn = &columnTuple->getColumn(1);
        if constexpr (isNullable) {
            auto* valueColumnNullable = DB::checkAndGetColumn<DB::ColumnNullable>(valueColumn);
            auto* tzColumnNullable = DB::checkAndGetColumn<DB::ColumnNullable>(tzColumn);
            YT_VERIFY(valueColumnNullable && tzColumnNullable);

            ValueNullMap_ = &valueColumnNullable->getNullMapData();
            TzNullMap_ = &tzColumnNullable->getNullMapData();
            valueColumn = &valueColumnNullable->getNestedColumn();
            tzColumn = &tzColumnNullable->getNestedColumn();
            YT_VERIFY(ValueNullMap_->size() == valueColumn->size());
            YT_VERIFY(TzNullMap_->size() == tzColumn->size());
        }

        YT_VERIFY(valueColumn->size() == tzColumn->size());
        ValueColumn_ = valueColumn;
        ValueData_ = ValueColumn_->size() > 0 ? ValueColumn_->getDataAt(0).data : nullptr;
        TzColumn_ = tzColumn;
        TzData_ = TzColumn_->size() > 0 ? reinterpret_cast<const DB::UInt16*>(TzColumn_->getDataAt(0).data) : nullptr;

        TzStringHolder_.clear();
        TzStringHolder_.reserve(ValueColumn_->size());

        CurrentValueIndex_ = 0;
    }

    void FillValueRange(TMutableRange<TUnversionedValue> values) override
    {
        YT_VERIFY(values.size() == ValueColumn_->size());

        for (int index = 0, count = std::ssize(values); index < count; ++index) {
            if constexpr (isNullable) {
                if (IsNull(index)) {
                    values[index] = MakeUnversionedNullValue();
                    continue;
                }
            }

            ui16 timezone = TzData_[index];
            values[index].Type = EValueType::String;

            #define TZ_XX(typeId, TChType) \
                if constexpr (TypeId == DB::TypeIndex::typeId) { \
                    auto* typedData = reinterpret_cast<const DB::TChType*>(ValueData_); \
                    if constexpr (LogicalType == ESimpleLogicalValueType::TzTimestamp) { \
                        auto val = ConvertDateTime64ToYTTimestamp(typedData[index]); \
                        TzStringHolder_.push_back(NTzTypes::MakeTzString<TTzIntegerType<LogicalType>>(val, timezone)); \
                    } else { \
                        TzStringHolder_.push_back(NTzTypes::MakeTzString<TTzIntegerType<LogicalType>>(typedData[index], timezone)); \
                    } \
                    values[index].Data.String = TzStringHolder_.back().c_str(); \
                    values[index].Length = TzStringHolder_.back().size(); \
                } else

            TZ_XX(Date, UInt16)
            TZ_XX(Date32, Int32)
            TZ_XX(DateTime, UInt32)
            TZ_XX(DateTime64, DateTime64)
            /* else */ {
                THROW_ERROR_EXCEPTION(
                    "Conversion of ClickHouse type %Qv to YT type system is not supported",
                    DataType_->getName());
            }

            #undef TZ_XX
        }
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        YT_ASSERT(CurrentValueIndex_ < std::ssize(*ValueColumn_));

        if (!writer) {
            ++CurrentValueIndex_;
            return;
        }

        auto writeValue = [&] {
            ui16 timezone = TzData_[CurrentValueIndex_];

            #define TZ_XX(typeId, TChType) \
                if constexpr (TypeId == DB::TypeIndex::typeId) { \
                    auto* typedData = reinterpret_cast<const DB::TChType*>(ValueData_); \
                    if constexpr (LogicalType == ESimpleLogicalValueType::TzTimestamp) { \
                        auto val = ConvertDateTime64ToYTTimestamp(typedData[CurrentValueIndex_]); \
                        writer->WriteBinaryString(NTzTypes::MakeTzString<TTzIntegerType<LogicalType>>(val, timezone)); \
                    } else { \
                        writer->WriteBinaryString(NTzTypes::MakeTzString<TTzIntegerType<LogicalType>>(typedData[CurrentValueIndex_], timezone)); \
                    } \
                } else

            TZ_XX(Date, UInt16)
            TZ_XX(Date32, Int32)
            TZ_XX(DateTime, UInt32)
            TZ_XX(DateTime64, DateTime64)
            /* else */ {
                THROW_ERROR_EXCEPTION(
                    "Conversion of ClickHouse type %Qv to YT type system is not supported",
                    DataType_->getName());
            }

            #undef TZ_XX
        };

        if constexpr (isNullable) {
            if (IsNull(CurrentValueIndex_)) {
                writer->WriteEntity();
            } else {
                writeValue();
            }
        } else {
            writeValue();
        }

        ++CurrentValueIndex_;
    }

    TLogicalTypePtr BuildLogicalType(bool /*annotateUnderlyingWithNativeType*/) const override
    {
        auto logicalType = SimpleLogicalType(LogicalType);
        if constexpr (isNullable) {
            return OptionalLogicalType(std::move(logicalType));
        } else {
            return logicalType;
        }
    }

private:
    const DB::DataTypePtr DataType_;

    const DB::NullMap* ValueNullMap_ = nullptr;
    const DB::NullMap* TzNullMap_ = nullptr;
    const DB::IColumn* ValueColumn_ = nullptr;
    const DB::IColumn* TzColumn_ = nullptr;
    const char* ValueData_ = nullptr;
    const DB::UInt16* TzData_ = nullptr;
    i64 CurrentValueIndex_ = 0;
    std::vector<std::string> TzStringHolder_;

    bool IsNull(i64 index) const
    {
        if constexpr (isNullable) {
            bool valueIsNull = (*ValueNullMap_)[index] != 0;
            bool tzIsNull = (*TzNullMap_)[index] != 0;
            if (valueIsNull != tzIsNull) {
                THROW_ERROR_EXCEPTION("Cannot convert time zone tuple because both tuple elements must be NULL or be present")
                    .With("index", index);
            }
            return valueIsNull;
        }
        return false;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TNullableConverter
    : public TConverterBase
{
public:
    TNullableConverter(const DB::DataTypePtr& dataType, TConverterPtr underlyingConverter)
        : TConverterBase(dataType)
        , UnderlyingConverter_(std::move(underlyingConverter))
    { }

    void InitColumn(const DB::IColumn* column) override
    {
        YT_VERIFY(column->isNullable());
        auto* columnNullable = DB::checkAndGetColumn<DB::ColumnNullable>(column);
        YT_VERIFY(columnNullable);
        NullColumn_ = &columnNullable->getNullMapColumn();
        NullData_ = &NullColumn_->getData();
        UnderlyingConverter_->InitColumn(&columnNullable->getNestedColumn());
        CurrentValueIndex_ = 0;
    }

    void FillValueRange(TMutableRange<TUnversionedValue> values) override
    {
        UnderlyingConverter_->FillValueRange(values);

        YT_VERIFY(NullData_->size() == values.size());

        for (int index = 0; index < static_cast<int>(NullData_->size()); ++index) {
            if ((*NullData_)[index]) {
                values[index] = MakeUnversionedNullValue();
            }
        }
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        if (!writer) {
            // Technically this can't happen since Nullable can't be enclosed in Nullable in CH.
            ++CurrentValueIndex_;
            UnderlyingConverter_->ExtractNextValueYson(nullptr);
            return;
        }

        if ((*NullData_)[CurrentValueIndex_]) {
            writer->WriteEntity();
            UnderlyingConverter_->ExtractNextValueYson(nullptr);
        } else {
            UnderlyingConverter_->ExtractNextValueYson(writer);
        }
        ++CurrentValueIndex_;
    }

    TLogicalTypePtr BuildLogicalType(bool annotateUnderlyingWithNativeType) const override
    {
        return OptionalLogicalType(UnderlyingConverter_->GetLogicalType(annotateUnderlyingWithNativeType));
    }

private:
    const DB::ColumnUInt8* NullColumn_ = nullptr;
    const DB::ColumnUInt8::Container* NullData_ = nullptr;
    i64 CurrentValueIndex_ = 0;
    const TConverterPtr UnderlyingConverter_;
};

////////////////////////////////////////////////////////////////////////////////

class TArrayConverter
    : public TConverterBase
{
public:
    TArrayConverter(const DB::DataTypePtr& dataType, TConverterPtr underlyingConverter)
        : TConverterBase(dataType)
        , UnderlyingConverter_(std::move(underlyingConverter))
    { }

    void InitColumn(const DB::IColumn* column) override
    {
        auto* columnArray = DB::checkAndGetColumn<DB::ColumnArray>(column);
        YT_VERIFY(columnArray);
        Offsets_ = &columnArray->getOffsets();
        CurrentValueIndex_ = 0;
        UnderlyingConverter_->InitColumn(&columnArray->getData());
    }

    void FillValueRange(TMutableRange<TUnversionedValue> /*values*/) override
    {
        // We should not get here.
        YT_ABORT();
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        auto beginOffset = CurrentValueIndex_ > 0 ? (*Offsets_)[CurrentValueIndex_ - 1] : 0;
        auto endOffset = (*Offsets_)[CurrentValueIndex_];

        if (!writer) {
            // Technically this can't happen since Array can't be enclosed in Nullable in CH.
            ++CurrentValueIndex_;
            while (beginOffset < endOffset) {
                UnderlyingConverter_->ExtractNextValueYson(nullptr);
                ++beginOffset;
            }
            return;
        }

        writer->WriteBeginList();
        while (beginOffset < endOffset) {
            UnderlyingConverter_->ExtractNextValueYson(writer);
            writer->WriteItemSeparator();
            ++beginOffset;
        }
        writer->WriteEndList();

        ++CurrentValueIndex_;
    }

    TLogicalTypePtr BuildLogicalType(bool annotateUnderlyingWithNativeType) const override
    {
        return ListLogicalType(UnderlyingConverter_->GetLogicalType(annotateUnderlyingWithNativeType));
    }

private:
    const DB::ColumnArray::Offsets* Offsets_ = nullptr;
    i64 CurrentValueIndex_ = 0;
    const TConverterPtr UnderlyingConverter_;
};

////////////////////////////////////////////////////////////////////////////////

class TMapConverter
    : public TConverterBase
{
public:
    TMapConverter(
        const DB::DataTypePtr& dataType,
        TConverterPtr keyConverter,
        TConverterPtr valueConverter,
        TConverterPtr nestedConverter)
        : TConverterBase(dataType)
        , KeyConverter_(std::move(keyConverter))
        , ValueConverter_(std::move(valueConverter))
        , NestedConverter_(std::move(nestedConverter))
    {
        YT_VERIFY(NestedConverter_);
    }

    void InitColumn(const DB::IColumn* column) override
    {
        auto* columnMap = DB::checkAndGetColumn<DB::ColumnMap>(column);
        YT_VERIFY(columnMap);
        NestedConverter_->InitColumn(columnMap->getNestedColumnPtr().get());
    }

    void FillValueRange(TMutableRange<TUnversionedValue> /*values*/) override
    {
        // We should not get here.
        YT_ABORT();
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        NestedConverter_->ExtractNextValueYson(writer);
    }

    TLogicalTypePtr BuildLogicalType(bool annotateUnderlyingWithNativeType) const override
    {
        return DictLogicalType(
            KeyConverter_->GetLogicalType(annotateUnderlyingWithNativeType),
            ValueConverter_->GetLogicalType(annotateUnderlyingWithNativeType));
    }

private:
    const TConverterPtr KeyConverter_;
    const TConverterPtr ValueConverter_;
    const TConverterPtr NestedConverter_;
};

////////////////////////////////////////////////////////////////////////////////

class TTupleConverter
    : public TConverterBase
{
public:
    TTupleConverter(
        const DB::DataTypePtr& dataType,
        std::vector<TConverterPtr> underlyingConverters,
        std::optional<std::vector<std::string>> elementNames)
        : TConverterBase(dataType)
        , UnderlyingConverters_(std::move(underlyingConverters))
        , ElementNames_(std::move(elementNames))
    {
        YT_VERIFY(!ElementNames_ || ElementNames_->size() == UnderlyingConverters_.size());
    }

    void InitColumn(const DB::IColumn* column) override
    {
        auto* columnTuple = DB::checkAndGetColumn<DB::ColumnTuple>(column);
        YT_VERIFY(columnTuple);
        YT_VERIFY(columnTuple->getColumns().size() == UnderlyingConverters_.size());
        for (const auto& [nestedColumn, underlyingConverter] : Zip(columnTuple->getColumns(), UnderlyingConverters_)) {
            underlyingConverter->InitColumn(&*nestedColumn);
        }
    }

    void FillValueRange(TMutableRange<TUnversionedValue> /*values*/) override
    {
        // We should not get here.
        YT_ABORT();
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        if (!writer) {
            for (const auto& underlyingConverter : UnderlyingConverters_) {
                underlyingConverter->ExtractNextValueYson(nullptr);
            }
            return;
        }

        writer->WriteBeginList();
        for (const auto& underlyingConverter : UnderlyingConverters_) {
            underlyingConverter->ExtractNextValueYson(writer);
            writer->WriteItemSeparator();
        }
        writer->WriteEndList();
    }

    TLogicalTypePtr BuildLogicalType(bool annotateUnderlyingWithNativeType) const override
    {
        if (!ElementNames_) {
            std::vector<TLogicalTypePtr> underlyingLogicalTypes;
            underlyingLogicalTypes.reserve(UnderlyingConverters_.size());
            for (const auto& underlyingConverter : UnderlyingConverters_) {
                underlyingLogicalTypes.emplace_back(underlyingConverter->GetLogicalType(annotateUnderlyingWithNativeType));
            }
            return TupleLogicalType(std::move(underlyingLogicalTypes));
        } else {
            std::vector<TStructField> structFields;
            structFields.reserve(UnderlyingConverters_.size());
            for (const auto& [underlyingConverter, elementName] : Zip(UnderlyingConverters_, *ElementNames_)) {
                structFields.push_back({
                    .Name = elementName,
                    .StableName = elementName,
                    .Type = underlyingConverter->GetLogicalType(annotateUnderlyingWithNativeType),
                });
            }
            return StructLogicalType(std::move(structFields), /*removedFieldStableNames*/ {});
        }
    }

private:
    const std::vector<TConverterPtr> UnderlyingConverters_;
    const std::optional<std::vector<std::string>> ElementNames_;
};

////////////////////////////////////////////////////////////////////////////////

template <class TUnderlyingIntegerType>
class TDecimalConverter
    : public TConverterBase
{
public:
    static_assert(std::is_same_v<TUnderlyingIntegerType, DB::Int32>
        || std::is_same_v<TUnderlyingIntegerType, DB::Int64>
        || std::is_same_v<TUnderlyingIntegerType, DB::Int128>
        || std::is_same_v<TUnderlyingIntegerType, DB::Int256>);

    using TClickHouseDecimal = DB::Decimal<TUnderlyingIntegerType>;
    using TDecimalColumn = DB::ColumnDecimal<TClickHouseDecimal>;
    static constexpr i64 DecimalSize = sizeof(TUnderlyingIntegerType);

    TDecimalConverter(const DB::DataTypePtr& dataType, int precision, int scale)
        : TConverterBase(dataType)
        , Precision_(precision)
        , Scale_(scale)
    { }

    void InitColumn(const DB::IColumn* column) override
    {
        Column_ = DB::checkAndGetColumn<TDecimalColumn>(column);
        YT_VERIFY(Column_);
        CurrentValueIndex_ = 0;
    }

    void FillValueRange(TMutableRange<TUnversionedValue> values) override
    {
        YT_VERIFY(values.size() == Column_->size());

        Buffer_.resize(values.size() * DecimalSize);

        const char* data = Column_->template getRawDataBegin<DecimalSize>();

        for (int index = 0; index < std::ssize(values); ++index) {
            const char* chValue = data + DecimalSize * index;
            char* ytValue = Buffer_.begin() + DecimalSize * index;
            DoConvertDecimal(ytValue, chValue);

            values[index].Type = EValueType::String;
            values[index].Data.String = ytValue;
            values[index].Length = DecimalSize;
        }
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        YT_VERIFY(CurrentValueIndex_ < static_cast<int>(Column_->size()));

        if (writer) {
            const char* data = Column_->template getRawDataBegin<DecimalSize>();
            const char* chValue = data + DecimalSize * CurrentValueIndex_;

            char ytValue[DecimalSize];
            DoConvertDecimal(ytValue, chValue);

            writer->WriteBinaryString(TStringBuf(ytValue, DecimalSize));
        }
        ++CurrentValueIndex_;
    }

    TLogicalTypePtr BuildLogicalType(bool /*annotateUnderlyingWithNativeType*/) const override
    {
        return DecimalLogicalType(Precision_, Scale_);
    }

private:
    int Precision_;
    int Scale_;

    const TDecimalColumn* Column_ = nullptr;
    i64 CurrentValueIndex_ = 0;
    // Buffer to store decimals in YT representation.
    TString Buffer_;

    void DoConvertDecimal(char* ytValue, const char* chValue)
    {
        if constexpr (std::is_same_v<TUnderlyingIntegerType, DB::Int32>) {
            i32 value;
            memcpy(&value, chValue, DecimalSize);
            TDecimal::WriteBinary32(Precision_, value, ytValue, DecimalSize);
        } else if constexpr (std::is_same_v<TUnderlyingIntegerType, DB::Int64>) {
            i64 value;
            memcpy(&value, chValue, DecimalSize);
            TDecimal::WriteBinary64(Precision_, value, ytValue, DecimalSize);
        } else if constexpr (std::is_same_v<TUnderlyingIntegerType, DB::Int128>) {
            TDecimal::TValue128 value;
            memcpy(&value, chValue, DecimalSize);
            TDecimal::WriteBinary128(Precision_, value, ytValue, DecimalSize);
        } else if constexpr (std::is_same_v<TUnderlyingIntegerType, DB::Int256>) {
            TDecimal::TValue256 value;
            memcpy(&value, chValue, DecimalSize);
            TDecimal::WriteBinary256(Precision_, value, ytValue, DecimalSize);
        } else {
            YT_ABORT();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

template <class TUnderlyingIntegerType>
class TEnumConverter
    : public TConverterBase
{
public:
    static_assert(std::is_same_v<TUnderlyingIntegerType, DB::Int8>
        || std::is_same_v<TUnderlyingIntegerType, DB::Int16>);

    using TDataTypeEnum = DB::DataTypeEnum<TUnderlyingIntegerType>;

    explicit TEnumConverter(const DB::DataTypePtr& dataType)
        : TConverterBase(dataType)
        , EnumType_(dynamic_pointer_cast<const TDataTypeEnum>(dataType))
    {
        YT_VERIFY(EnumType_);
    }

    void InitColumn(const DB::IColumn* column) override
    {
        Column_ = column;
        Data_ = reinterpret_cast<const TUnderlyingIntegerType*>(column->getDataAt(0).data);
        CurrentValueIndex_ = 0;
    }

    void FillValueRange(TMutableRange<TUnversionedValue> values) override
    {
        YT_VERIFY(values.size() == Column_->size());

        for (int index = 0; index < std::ssize(values); ++index) {
            auto stringRef = EnumType_->getNameForValue(Data_[index]);
            values[index] = MakeUnversionedStringValue(
                TStringBuf(stringRef.data, stringRef.size));
        }
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        YT_ASSERT(CurrentValueIndex_ < std::ssize(*Column_));

        if (!writer) {
            ++CurrentValueIndex_;
            return;
        }

        auto stringRef = EnumType_->getNameForValue(Data_[CurrentValueIndex_]);
        writer->WriteBinaryString(TStringBuf(stringRef.data, stringRef.size));

        ++CurrentValueIndex_;
    }

    TLogicalTypePtr BuildLogicalType(bool /*annotateUnderlyingWithNativeType*/) const override
    {
        return SimpleLogicalType(ESimpleLogicalValueType::String);
    }

private:
    const std::shared_ptr<const TDataTypeEnum> EnumType_;
    const DB::IColumn* Column_ = nullptr;
    const TUnderlyingIntegerType* Data_ = nullptr;
    i64 CurrentValueIndex_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

template <class TIPAddressType>
class TIPAddressConverter
    : public TConverterBase
{
public:
    static_assert(std::is_same_v<TIPAddressType, DB::IPv4>
        || std::is_same_v<TIPAddressType, DB::IPv6>);

    // Trailing zero byte is counted.
    static constexpr i64 IPAddressMaxTextLength = (std::is_same_v<TIPAddressType, DB::IPv4>)
        ? (IPV4_MAX_TEXT_LENGTH + 1)
        : (IPV6_MAX_TEXT_LENGTH + 1);

    explicit TIPAddressConverter(const DB::DataTypePtr& dataType)
        : TConverterBase(dataType)
    { }

    void InitColumn(const DB::IColumn* column) override
    {
        Column_ = column;
        Data_ = reinterpret_cast<const TIPAddressType*>(column->getDataAt(0).data);
        CurrentValueIndex_ = 0;
    }

    void FillValueRange(TMutableRange<TUnversionedValue> values) override
    {
        YT_VERIFY(values.size() == Column_->size());

        Buffer_.resize(values.size() * IPAddressMaxTextLength);

        for (int index = 0; index < std::ssize(values); ++index) {
            const auto* chValue = Data_ + index;
            char* ytValue = Buffer_.begin() + IPAddressMaxTextLength * index;
            DoConvertIPAddress(ytValue, chValue);
            values[index] = MakeUnversionedStringValue(ytValue, strlen(ytValue));
        }
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        YT_ASSERT(CurrentValueIndex_ < std::ssize(*Column_));

        if (!writer) {
            ++CurrentValueIndex_;
            return;
        }

        const auto* chValue = Data_ + CurrentValueIndex_;
        char ytValue[IPAddressMaxTextLength];
        DoConvertIPAddress(ytValue, chValue);
        writer->WriteBinaryString(TStringBuf(ytValue, strlen(ytValue)));

        ++CurrentValueIndex_;
    }

    TLogicalTypePtr BuildLogicalType(bool /*annotateUnderlyingWithNativeType*/) const override
    {
        return SimpleLogicalType(ESimpleLogicalValueType::String);
    }

private:
    const DB::IColumn* Column_ = nullptr;
    const TIPAddressType* Data_ = nullptr;
    i64 CurrentValueIndex_ = 0;
    // Buffer to store formatted addresses.
    TString Buffer_;

    void DoConvertIPAddress(char* ytValue, const TIPAddressType* ip)
    {
        if constexpr (std::is_same_v<TIPAddressType, DB::IPv4>) {
            DB::formatIPv4(reinterpret_cast<const unsigned char *>(ip), ytValue);
        } else if constexpr (std::is_same_v<TIPAddressType, DB::IPv6>) {
            DB::formatIPv6(reinterpret_cast<const unsigned char *>(ip), ytValue);
        } else {
            YT_ABORT();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TLowCardinalityConverter
    : public TConverterBase
{
public:
    TLowCardinalityConverter(const DB::DataTypePtr& dataType, TConverterPtr underlyingConverter)
        : TConverterBase(dataType)
        , UnderlyingConverter_(std::move(underlyingConverter))
    { }

    void InitColumn(const DB::IColumn* column) override
    {
        LowCardinalityColumn_ = DB::checkAndGetColumn<DB::ColumnLowCardinality>(column);
        YT_VERIFY(LowCardinalityColumn_);

        FullColumn_ = nullptr;

        UnderlyingConverter_->InitColumn(LowCardinalityColumn_->getDictionary().getNestedColumn().get());
    }

    void FillValueRange(TMutableRange<TUnversionedValue> values) override
    {
        YT_VERIFY(!FullColumn_);

        std::vector<TUnversionedValue> dictionaryValues(LowCardinalityColumn_->getDictionary().size());
        UnderlyingConverter_->FillValueRange(TMutableRange(dictionaryValues));

        for (size_t index = 0; index < values.size(); ++index) {
            values[index] = dictionaryValues[LowCardinalityColumn_->getIndexAt(index)];
        }
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        // NB: It's possible to make this code more efficient and without full column materialization.
        // However, it would require a new virtual method `SetCurrentValueIndex`, to move the current position,
        // and this would complicate the interface.
        // Since ExtractNextValueYson is only used for composite types, the profit is likely to be negligible,
        // so we just fall back to the full column for now.
        if (!FullColumn_) {
            FullColumn_ = LowCardinalityColumn_->convertToFullColumn();
            UnderlyingConverter_->InitColumn(FullColumn_.get());
        }
        UnderlyingConverter_->ExtractNextValueYson(writer);
    }

    TLogicalTypePtr BuildLogicalType(bool annotateUnderlyingWithNativeType) const override
    {
        return UnderlyingConverter_->GetLogicalType(annotateUnderlyingWithNativeType);
    }

private:
    const DB::ColumnLowCardinality* LowCardinalityColumn_;
    const TConverterPtr UnderlyingConverter_;

    DB::ColumnPtr FullColumn_;
};

////////////////////////////////////////////////////////////////////////////////

class TUnsupportedTypesToStringConverter
    : public TConverterBase
{
public:
    explicit TUnsupportedTypesToStringConverter(DB::DataTypePtr dataType)
        : TConverterBase(dataType)
        , DataType_(std::move(dataType))
        , UnderlyingConverter_(
            std::make_unique<TSimpleValueConverter<DB::TypeIndex::String, ESimpleLogicalValueType::String>>(
                std::make_shared<DB::DataTypeString>()))
    { }

    void InitColumn(const DB::IColumn* column) override
    {
        static DB::FormatSettings formatSettings;

        StringColumn_ = DB::ColumnString::create();
        const auto serialization = DataType_->getDefaultSerialization();

        DB::ColumnStringHelpers::WriteHelper writeHelper(*StringColumn_, column->size());
        auto& writeBuffer = writeHelper.getWriteBuffer();
        for (size_t index = 0; index < column->size(); ++index) {
            serialization->serializeText(*column, index, writeBuffer, formatSettings);
            writeHelper.rowWritten();
        }
        writeHelper.finalize();

        UnderlyingConverter_->InitColumn(StringColumn_.get());
    }

    void FillValueRange(TMutableRange<TUnversionedValue> values) override
    {
        UnderlyingConverter_->FillValueRange(values);
    }

    void ExtractNextValueYson(TCheckedInDebugYsonTokenWriter* writer) override
    {
        UnderlyingConverter_->ExtractNextValueYson(writer);
    }

    TLogicalTypePtr BuildLogicalType(bool /*annotateUnderlyingWithNativeType*/) const override
    {
        return UnderlyingConverter_->GetLogicalType(/*annotateWithNativeType*/ false);
    }

private:
    const DB::DataTypePtr DataType_;
    const TConverterPtr UnderlyingConverter_;

    DB::ColumnString::MutablePtr StringColumn_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TCHToYTConverter::TImpl
{
public:
    TImpl(DB::DataTypePtr dataType, TLogicalTypePtr logicalTypeHint, TConversionSettingsPtr settings)
        : DataType_(std::move(dataType))
        , Settings_(std::move(settings))
        , RootConverter_(CreateConverter(DataType_, logicalTypeHint))
    { }

    TLogicalTypePtr GetLogicalType() const
    {
        return RootConverter_->GetLogicalType(Settings_->Composite->AnnotateResultSchemaWithNativeTypes);
    }

    TUnversionedValueRange ConvertColumnToUnversionedValues(const DB::ColumnPtr& column)
    {
        // Note that this assignment sets all value ids to zero.
        CurrentValues_.assign(column->size(), MakeUnversionedSentinelValue(EValueType::TheBottom));
        Buffer_.Clear();
        // We save current column to be able to prolong its lifetime until next call of
        // ConvertColumnToUnversionedValues. This allows us to form string-like unversioned values
        // pointing directly to the input column.
        // TODO(dakovalkov): support const columns without conversion to full column.
        CurrentColumn_ = column->convertToFullColumnIfConst();

        RootConverter_->InitColumn(CurrentColumn_.get());

        auto logicalType = RootConverter_->GetLogicalType(/*annotateWithNativeType*/ false);
        bool isDecimal = (logicalType->GetMetatype() == ELogicalMetatype::Decimal ||
            (logicalType->GetMetatype() == ELogicalMetatype::Optional && logicalType->GetElement()->GetMetatype() == ELogicalMetatype::Decimal));

        if (IsV1Type(logicalType) || isDecimal) {
            RootConverter_->FillValueRange(CurrentValues_);
        } else {
            if (!RootConverter_->TryFillCompositeValueRange(CurrentValues_, &Buffer_)) {
                TBufferOutput output(Buffer_);
                TZeroCopyOutputStreamWriter streamWriter(&output);
                std::vector<size_t> offsets = {0};
                for (size_t index = 0; index < column->size(); ++index) {
                    TCheckedInDebugYsonTokenWriter writer(&streamWriter);
                    RootConverter_->ExtractNextValueYson(&writer);
                    offsets.emplace_back(streamWriter.GetTotalWrittenSize());
                }
                for (size_t index = 0; index < column->size(); ++index) {
                    CurrentValues_[index].Type = EValueType::Composite;
                    CurrentValues_[index].Data.String = Buffer_.data() + offsets[index];
                    CurrentValues_[index].Length = offsets[index + 1] - offsets[index];
                }
            }
            #ifndef NDEBUG

            // Validate that we formed valid YSONs (I know that TCheckedInDebugYsonTokenWriter
            // already does that, but nevertheless let's make sure I didn't mess up with offsets).
            for (size_t index = 0; index < column->size(); ++index) {
                try {
                    TNullYsonConsumer consumer;
                    TMemoryInput input(CurrentValues_[index].Data.String, CurrentValues_[index].Length);
                    TYsonInput ysonInput(&input);
                    ParseYson(ysonInput, &consumer);
                } catch (const std::exception& ex) {
                    YT_TLOG_FATAL("Error while converting value")
                        .With("Index", index)
                        .With(ex);
                }
            }

            #endif
        }

        #ifndef NDEBUG

        // Assert that we did not forget to fill any of the values.
        for (const auto& value : CurrentValues_) {
            YT_VERIFY(value.Type != EValueType::TheBottom);
        }

        #endif

        return CurrentValues_;
    }

private:
    const DB::DataTypePtr DataType_;
    TConversionSettingsPtr Settings_;

    const TConverterPtr RootConverter_;

    DB::ColumnPtr CurrentColumn_;
    std::vector<TUnversionedValue> CurrentValues_;
    TBuffer Buffer_;

    TConverterPtr CreateSimpleValueConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& logicalTypeHint) const
    {
        switch (dataType->getTypeId()) {
            #define XX(typeId, simpleLogicalValueType) \
                case DB::TypeIndex::typeId: \
                    return std::make_unique<TSimpleValueConverter<DB::TypeIndex::typeId, ESimpleLogicalValueType::simpleLogicalValueType>>(dataType);

            #define TZ_XX(typeId, simpleLogicalValueType) \
                case DB::TypeIndex::typeId: { \
                    if (auto typeHint = ExtractSimpleTypeHint(logicalTypeHint); typeHint.has_value() && *typeHint == ESimpleLogicalValueType::Tz##simpleLogicalValueType) { \
                        return std::make_unique<TSimpleValueConverter<DB::TypeIndex::typeId, ESimpleLogicalValueType::Tz##simpleLogicalValueType>>(dataType); \
                    } else { \
                        return std::make_unique<TSimpleValueConverter<DB::TypeIndex::typeId, ESimpleLogicalValueType::simpleLogicalValueType>>(dataType); \
                    } \
                }

            XX(Int8, Int8)
            XX(Int16, Int16)
            XX(Int32, Int32)
            XX(Int64, Int64)
            XX(UInt16, Uint16)
            XX(UInt32, Uint32)
            XX(UInt64, Uint64)
            XX(Float32, Float)
            XX(Float64, Double)
            XX(String, String)
            TZ_XX(Date, Date)
            TZ_XX(Date32, Date32)
            XX(Interval, Interval64)

            case DB::TypeIndex::UInt8:
                if (DB::isBool(dataType)) {
                    // Nothing is a special value standing for boolean for simplicity.
                    return std::make_unique<TSimpleValueConverter<DB::TypeIndex::Nothing, ESimpleLogicalValueType::Boolean>>(dataType);
                } else {
                    return std::make_unique<TSimpleValueConverter<DB::TypeIndex::UInt8, ESimpleLogicalValueType::Uint8>>(dataType);
                }
            case DB::TypeIndex::DateTime:
            {
                if (auto typeHint = ExtractSimpleTypeHint(logicalTypeHint); typeHint.has_value() && *typeHint == ESimpleLogicalValueType::TzDatetime) {
                    return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime, ESimpleLogicalValueType::TzDatetime>>(dataType);
                } else {
                    bool haveTimezone = static_cast<const DB::DataTypeDateTime*>(dataType.get())->hasExplicitTimeZone();
                    if (haveTimezone) {
                        return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime, ESimpleLogicalValueType::TzDatetime>>(dataType);
                    } else {
                        return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime, ESimpleLogicalValueType::Datetime>>(dataType);
                    }
                }
            }
            case DB::TypeIndex::DateTime64:
            {
                int scale = DB::getDecimalScale(*dataType);
                if (scale != 0 && scale != 6) {
                    if (Settings_->Composite->ConvertUnsupportedTypesToString) {
                        return CreateUnsupportedTypesToStringConverter(dataType, logicalTypeHint);
                    }

                    THROW_ERROR_EXCEPTION("ClickHouse type %Qv with scale %v is not representable as YT type: "
                        "possible scales are 0 for YT Datetime64 and 6 for YT Timestamp64",
                        DataType_->getName(),
                        scale);
                }

                if (auto elementType = ExtractSimpleTypeHint(logicalTypeHint); elementType.has_value()) {
                    if (*elementType == ESimpleLogicalValueType::TzTimestamp) {
                        return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::TzTimestamp>>(dataType);
                    } else if (*elementType == ESimpleLogicalValueType::TzTimestamp64) {
                        // Conversion from DateTime64(0) to DateTime64(6) has been done by the CH engine.
                        YT_ASSERT(scale == 6);
                        return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::TzTimestamp64>>(dataType);
                    } else if (*elementType == ESimpleLogicalValueType::TzDatetime64) {
                        return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::TzDatetime64>>(dataType);
                    } else if (*elementType == ESimpleLogicalValueType::Timestamp) {
                        return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::Timestamp>>(dataType);
                    } else if (*elementType == ESimpleLogicalValueType::Timestamp64) {
                        // Conversion from DateTime64(0) to DateTime64(6) has been done by the CH engine.
                        YT_ASSERT(scale == 6);
                        return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::Timestamp64>>(dataType);
                    } else if (*elementType == ESimpleLogicalValueType::Datetime64) {
                        return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::Datetime64>>(dataType);
                    } else {
                        THROW_ERROR_EXCEPTION("ClickHouse type %Qv with scale %v is not representable as YT type %Qlv",
                            DataType_->getName(),
                            scale,
                            *elementType);
                    }
                } else {
                    bool haveTimezone = static_cast<const DB::DataTypeDateTime64*>(dataType.get())->hasExplicitTimeZone();

                    if (scale == 0) {
                        if (haveTimezone) {
                            return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::TzDatetime64>>(dataType);
                        } else {
                            return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::Datetime64>>(dataType);
                        }
                    } else {
                        if (haveTimezone) {
                            return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::TzTimestamp64>>(dataType);
                        } else {
                            return std::make_unique<TSimpleValueConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::Timestamp64>>(dataType);
                        }
                    }
                }
            }

            #undef XX
            #undef TZ_XX

            default:
                YT_ABORT();
        }
    }

    TConverterPtr CreateNullableConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& logicalTypeHint) const
    {
        auto dataTypeNullable = dynamic_pointer_cast<const DB::DataTypeNullable>(dataType);
        YT_VERIFY(dataTypeNullable);
        TLogicalTypePtr nestedLogicalTypeHint;
        if (logicalTypeHint && logicalTypeHint->GetMetatype() == ELogicalMetatype::Optional) {
            nestedLogicalTypeHint = logicalTypeHint->AsOptionalTypeRef().GetElement();
        }
        auto underlyingConverter = CreateConverter(dataTypeNullable->getNestedType(), nestedLogicalTypeHint);
        return std::make_unique<TNullableConverter>(dataType, std::move(underlyingConverter));
    }

    TConverterPtr CreateArrayConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& logicalTypeHint) const
    {
        auto dataTypeArray = dynamic_pointer_cast<const DB::DataTypeArray>(dataType);
        YT_VERIFY(dataTypeArray);
        TLogicalTypePtr nestedLogicalTypeHint;
        if (logicalTypeHint && logicalTypeHint->GetMetatype() == ELogicalMetatype::List) {
            nestedLogicalTypeHint = logicalTypeHint->AsListTypeRef().GetElement();
        }
        auto underlyingConverter = CreateConverter(dataTypeArray->getNestedType(), nestedLogicalTypeHint);
        return std::make_unique<TArrayConverter>(dataType, std::move(underlyingConverter));
    }

    template <DB::TypeIndex TypeId, ESimpleLogicalValueType LogicalType>
    TConverterPtr DoCreateTzTupleConverter(const DB::DataTypePtr& dataType, bool isNullable) const
    {
        if (isNullable) {
            return std::make_unique<TTzTupleConverter<TypeId, LogicalType, true>>(dataType);
        } else {
            return std::make_unique<TTzTupleConverter<TypeId, LogicalType, false>>(dataType);
        }
    }

    TConverterPtr CreateTzTupleConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& logicalTypeHint) const
    {
        auto dataTypeTuple = dynamic_pointer_cast<const DB::DataTypeTuple>(dataType);
        YT_VERIFY(dataTypeTuple);
        const auto& elements = dataTypeTuple->getElements();

        auto targetType = *ExtractSimpleTypeHint(logicalTypeHint);
        auto notRepresentableError = [&] () {
            return TError("ClickHouse type %Qv is not representable as YT type %Qlv",
                dataType->getName(),
                targetType)
                .With("docs", "https://ytsaurus.tech/docs/en/user-guide/storage/data-types#time_zones");
        };
        if (elements.size() != 2) {
            THROW_ERROR notRepresentableError();
        }

        bool isValueNullable = elements[0]->isNullable();
        bool isTzNullable = elements[1]->isNullable();
        if (isValueNullable ^ isTzNullable) {
            THROW_ERROR_EXCEPTION(
                "ClickHouse type %Qv is not representable as YT type %Qlv"
                ": both tuple elements must be NULL or be present",
                dataType->getName(),
                *logicalTypeHint);
        }

        auto tzNestedType = isTzNullable
            ? dynamic_pointer_cast<const DB::DataTypeNullable>(elements[1])->getNestedType()
            : elements[1];
        if (tzNestedType->getTypeId() != DB::TypeIndex::UInt16) {
            THROW_ERROR notRepresentableError();
        }

        auto valueNestedType = isValueNullable
            ? dynamic_pointer_cast<const DB::DataTypeNullable>(elements[0])->getNestedType()
            : elements[0];
        switch (valueNestedType->getTypeId()) {
            case DB::TypeIndex::Date:
                if (targetType != ESimpleLogicalValueType::TzDate) {
                    THROW_ERROR notRepresentableError();
                }
                return DoCreateTzTupleConverter<DB::TypeIndex::Date, ESimpleLogicalValueType::TzDate>(dataType, isValueNullable);
            case DB::TypeIndex::Date32:
                if (targetType != ESimpleLogicalValueType::TzDate32) {
                    THROW_ERROR notRepresentableError();
                }
                return DoCreateTzTupleConverter<DB::TypeIndex::Date32, ESimpleLogicalValueType::TzDate32>(dataType, isValueNullable);
            case DB::TypeIndex::DateTime:
                if (targetType != ESimpleLogicalValueType::TzDatetime) {
                    THROW_ERROR notRepresentableError();
                }
                return DoCreateTzTupleConverter<DB::TypeIndex::DateTime, ESimpleLogicalValueType::TzDatetime>(dataType, isValueNullable);
            case DB::TypeIndex::DateTime64: {
                int scale = DB::getDecimalScale(*valueNestedType);
                if (scale != 0 && scale != 6) {
                    THROW_ERROR_EXCEPTION("ClickHouse type %Qv with scale %v is not representable as YT type: "
                        "possible scales are 0 for YT Datetime64 and 6 for YT Timestamp64",
                        DataType_->getName(),
                        scale);
                }

                auto validateTargetScale = [&] (int targetScale) {
                    if (scale != targetScale) {
                        THROW_ERROR_EXCEPTION("ClickHouse type %Qv (inside %Qv) with scale %v is not representable as "
                            "YT type %Qlv with scale %v",
                            valueNestedType->getName(),
                            DataType_->getName(),
                            scale,
                            *logicalTypeHint,
                            targetScale);
                    }
                };

                switch (targetType) {
                    case ESimpleLogicalValueType::TzDatetime64:
                        validateTargetScale(/*targetScale*/ 0);
                        return DoCreateTzTupleConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::TzDatetime64>(dataType, isValueNullable);
                    case ESimpleLogicalValueType::TzTimestamp64:
                        validateTargetScale(/*targetScale*/ 6);
                        return DoCreateTzTupleConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::TzTimestamp64>(dataType, isValueNullable);
                    case ESimpleLogicalValueType::TzTimestamp:
                        validateTargetScale(/*targetScale*/ 6);
                        return DoCreateTzTupleConverter<DB::TypeIndex::DateTime64, ESimpleLogicalValueType::TzTimestamp>(dataType, isValueNullable);
                    default:
                        THROW_ERROR notRepresentableError();
                }
            }
            default:
                THROW_ERROR notRepresentableError();
        }
    }

    TConverterPtr CreateTupleConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& logicalTypeHint) const
    {
        auto dataTypeTuple = dynamic_pointer_cast<const DB::DataTypeTuple>(dataType);
        YT_VERIFY(dataTypeTuple);

        const std::vector<TLogicalTypePtr>* nestedLogicalTypeHints = nullptr;
        std::vector<TLogicalTypePtr> structFieldTypes;
        if (logicalTypeHint) {
            if (logicalTypeHint->GetMetatype() == ELogicalMetatype::Struct) {
                for (const auto& field : logicalTypeHint->AsStructTypeRef().GetFields()) {
                    structFieldTypes.push_back(field.Type);
                }
                nestedLogicalTypeHints = &structFieldTypes;
            } else if (logicalTypeHint->GetMetatype() == ELogicalMetatype::Tuple) {
                nestedLogicalTypeHints = &(logicalTypeHint->AsTupleTypeRef().GetElements());
            }
        }

        std::vector<TConverterPtr> underlyingConverters;
        auto elementNames = dataTypeTuple->getElementNames();
        underlyingConverters.reserve(dataTypeTuple->getElements().size());
        for (int i = 0; i < std::ssize(dataTypeTuple->getElements()); ++i) {
            // On `INSERT INTO t VALUES ...` types' sizes are checked before on data parsing, so we can't go out of bounds
            underlyingConverters.emplace_back(
                CreateConverter(
                    dataTypeTuple->getElements()[i],
                    nestedLogicalTypeHints ? (*nestedLogicalTypeHints)[i] : nullptr));
        }
        return std::make_unique<TTupleConverter>(
            dataType,
            std::move(underlyingConverters),
            dataTypeTuple->haveExplicitNames() ? std::make_optional(elementNames) : std::nullopt);
    }

    TConverterPtr CreateDecimalConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& logicalTypeHint) const
    {
        int precision = DB::getDecimalPrecision(*dataType);
        int scale = DB::getDecimalScale(*dataType);

        if (precision > MaxSupportedCHDecimalPrecision) {
            if (Settings_->Composite->ConvertUnsupportedTypesToString) {
                return CreateUnsupportedTypesToStringConverter(dataType, logicalTypeHint);
            } else {
                THROW_ERROR_EXCEPTION("ClickHouse type %Qv is not representable as YT type: "
                    "maximum decimal precision in YT is %v",
                    DataType_->getName(), MaxSupportedCHDecimalPrecision)
                    .With("docs", "https://ytsaurus.tech/docs/en/user-guide/storage/data-types#schema_decimal");
            }
        }

        switch (dataType->getTypeId()) {
            case DB::TypeIndex::Decimal32:
                return std::make_unique<TDecimalConverter<DB::Int32>>(dataType, precision, scale);
            case DB::TypeIndex::Decimal64:
                return std::make_unique<TDecimalConverter<DB::Int64>>(dataType, precision, scale);
            case DB::TypeIndex::Decimal128:
                return std::make_unique<TDecimalConverter<DB::Int128>>(dataType, precision, scale);
            case DB::TypeIndex::Decimal256:
                return std::make_unique<TDecimalConverter<DB::Int256>>(dataType, precision, scale);
            default:
                YT_ABORT();
        }
    }

    TConverterPtr CreateEnumConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& /*logicalTypeHint*/) const
    {
        switch (dataType->getTypeId()) {
            case DB::TypeIndex::Enum8:
                return std::make_unique<TEnumConverter<DB::DataTypeEnum8::FieldType>>(dataType);
            case DB::TypeIndex::Enum16:
                return std::make_unique<TEnumConverter<DB::DataTypeEnum16::FieldType>>(dataType);
            default:
                YT_ABORT();
        }
    }

    TConverterPtr CreateIPAddressConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& /*logicalTypeHint*/) const
    {
        switch (dataType->getTypeId()) {
            case DB::TypeIndex::IPv4:
                return std::make_unique<TIPAddressConverter<DB::DataTypeIPv4::FieldType>>(dataType);
            case DB::TypeIndex::IPv6:
                return std::make_unique<TIPAddressConverter<DB::DataTypeIPv6::FieldType>>(dataType);
            default:
                YT_ABORT();
        }
    }

    TConverterPtr CreateLowCardinalityConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& logicalTypeHint) const
    {
        auto dataTypeLowCardinality = dynamic_pointer_cast<const DB::DataTypeLowCardinality>(dataType);
        YT_VERIFY(dataTypeLowCardinality);
        auto underlyingConverter = CreateConverter(dataTypeLowCardinality->getDictionaryType(), logicalTypeHint);
        return std::make_unique<TLowCardinalityConverter>(dataType, std::move(underlyingConverter));
    }

    TConverterPtr CreateMapConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& logicalTypeHint) const
    {
        auto dataTypeMap = dynamic_pointer_cast<const DB::DataTypeMap>(dataType);
        YT_VERIFY(dataTypeMap);

        TLogicalTypePtr keyLogicalTypeHint;
        TLogicalTypePtr valueLogicalTypeHint;
        TLogicalTypePtr nestedLogicalTypeHint;
        if (logicalTypeHint && logicalTypeHint->GetMetatype() == ELogicalMetatype::Dict) {
            const auto& dictTypeHint = logicalTypeHint->AsDictTypeRef();
            keyLogicalTypeHint = dictTypeHint.GetKey();
            valueLogicalTypeHint = dictTypeHint.GetValue();
            nestedLogicalTypeHint = ListLogicalType(TupleLogicalType({keyLogicalTypeHint, valueLogicalTypeHint}));
        }

        auto keyConverter = CreateConverter(dataTypeMap->getKeyType(), keyLogicalTypeHint);
        auto valueConverter = CreateConverter(dataTypeMap->getValueType(), valueLogicalTypeHint);
        auto nestedConverter = CreateArrayConverter(dataTypeMap->getNestedType(), nestedLogicalTypeHint);
        return std::make_unique<TMapConverter>(
            dataType,
            std::move(keyConverter),
            std::move(valueConverter),
            std::move(nestedConverter));
    }

    TConverterPtr CreateMinMaxAggregateStateConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& logicalTypeHint) const
    {
        const auto& stateType = static_cast<const DB::DataTypeAggregateFunction&>(*dataType);
        auto function = stateType.getFunction();
        auto argumentTypes = stateType.getArgumentsDataTypes();
        if (!stateType.getParameters().empty() || argumentTypes.size() != 1) {
            return nullptr;
        }

        const auto& argumentType = argumentTypes[0];
        auto functionName = function->getName();
        auto aggregateFunction = TryParseEnum<EAggregateFunction>(functionName);
        const auto* typeHint = logicalTypeHint && logicalTypeHint->GetMetatype() == ELogicalMetatype::AggregateState
            ? &logicalTypeHint->AsAggregateStateTypeRef()
            : nullptr;

        if (argumentType->onlyNull() && functionName == "nothingNull" && typeHint &&
            (typeHint->GetFunction() == EAggregateFunction::Min || typeHint->GetFunction() == EAggregateFunction::Max))
        {
            auto logicalValueType = ExtractSimpleTypeHint(typeHint->GetArgumentType());
            if (logicalValueType == ESimpleLogicalValueType::Null || logicalValueType == ESimpleLogicalValueType::Void) {
                return std::make_unique<TMinMaxAggregateStateConverter>(
                    dataType,
                    argumentType,
                    /*argumentConverter*/ nullptr,
                    logicalTypeHint);
            }
            return nullptr;
        }
        if (!aggregateFunction ||
            (*aggregateFunction != EAggregateFunction::Min && *aggregateFunction != EAggregateFunction::Max))
        {
            return nullptr;
        }

        auto argumentTypeId = argumentType->getTypeId();
        TConverterPtr argumentConverter;
        if (DB::isNativeNumber(argumentType)) {
            argumentConverter = CreateSimpleValueConverter(argumentType, /*logicalTypeHint*/ nullptr);
        } else if (argumentTypeId == DB::TypeIndex::String ||
            argumentTypeId == DB::TypeIndex::Date ||
            argumentTypeId == DB::TypeIndex::Date32 ||
            argumentTypeId == DB::TypeIndex::DateTime ||
            argumentTypeId == DB::TypeIndex::DateTime64 ||
            argumentTypeId == DB::TypeIndex::Interval)
        {
            if (argumentTypeId == DB::TypeIndex::DateTime64 &&
                DB::getDecimalScale(*argumentType) != 0 &&
                DB::getDecimalScale(*argumentType) != 6)
            {
                return nullptr;
            }
            if (argumentTypeId == DB::TypeIndex::Interval &&
                static_cast<const DB::DataTypeInterval&>(*argumentType).getKind() != DB::IntervalKind::Kind::Microsecond)
            {
                return nullptr;
            }
            argumentConverter = CreateSimpleValueConverter(argumentType, typeHint ? typeHint->GetArgumentType() : nullptr);
        } else {
            return nullptr;
        }

        auto logicalArgumentType = argumentConverter->GetLogicalType(/*annotateWithNativeType*/ false);
        auto logicalValueType = logicalArgumentType->AsSimpleTypeRef().GetElement();
        if (typeHint) {
            auto hint = ExtractSimpleTypeHint(typeHint->GetArgumentType());
            if ((logicalValueType == ESimpleLogicalValueType::String && hint == ESimpleLogicalValueType::Utf8) ||
                (logicalValueType == ESimpleLogicalValueType::Interval64 && hint == ESimpleLogicalValueType::Interval))
            {
                logicalArgumentType = typeHint->GetArgumentType();
            }
        }
        auto logicalType = AggregateStateLogicalType(*aggregateFunction, std::move(logicalArgumentType));
        if (logicalTypeHint && *logicalTypeHint != *logicalType) {
            THROW_ERROR_EXCEPTION("Cannot write ClickHouse aggregate state %Qv as YT type %Qv",
                dataType->getName(),
                *logicalTypeHint);
        }
        return std::make_unique<TMinMaxAggregateStateConverter>(
            dataType,
            argumentType,
            std::move(argumentConverter),
            std::move(logicalType));
    }

    TConverterPtr CreateUnsupportedTypesToStringConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& /*logicalTypeHint*/) const
    {
        return std::make_unique<TUnsupportedTypesToStringConverter>(dataType);
    }

    template <class TArgument>
    TConverterPtr CreateNumericAggregateStateConverter(
        const DB::DataTypePtr& dataType,
        const DB::IAggregateFunction& function,
        EAggregateFunction aggregateFunction,
        TLogicalTypePtr logicalType) const
    {
        using TValue = DB::NearestFieldType<TArgument>;
        if (aggregateFunction == EAggregateFunction::Sum) {
            using TSum = DB::AggregateFunctionSum<
                TArgument,
                TValue,
                DB::AggregateFunctionSumData<TValue>,
                DB::AggregateFunctionTypeSum
            >;
            if (dynamic_cast<const TSum*>(&function)) {
                return std::make_unique<TNumericAggregateStateConverter<TValue, false>>(dataType, std::move(logicalType));
            }
        } else if (dynamic_cast<const DB::AggregateFunctionAvg<TArgument>*>(&function)) {
            return std::make_unique<TNumericAggregateStateConverter<TValue, true>>(dataType, std::move(logicalType));
        }
        return nullptr;
    }

    TConverterPtr CreateSumAvgAggregateStateConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& logicalTypeHint) const
    {
        const auto& stateType = static_cast<const DB::DataTypeAggregateFunction&>(*dataType);
        auto function = stateType.getFunction();
        auto argumentTypes = stateType.getArgumentsDataTypes();
        if (!stateType.getParameters().empty() || argumentTypes.size() != 1) {
            return nullptr;
        }

        const auto& argumentType = argumentTypes[0];
        auto aggregateFunction = TryParseEnum<EAggregateFunction>(function->getName());
        if (!aggregateFunction ||
            (*aggregateFunction != EAggregateFunction::Sum && *aggregateFunction != EAggregateFunction::Avg) ||
            !DB::isNativeNumber(argumentType))
        {
            return nullptr;
        }

        auto argumentConverter = CreateSimpleValueConverter(argumentType, /*logicalTypeHint*/ nullptr);
        auto logicalArgumentType = argumentConverter->GetLogicalType(/*annotateWithNativeType*/ false);
        auto logicalValueType = logicalArgumentType->AsSimpleTypeRef().GetElement();
        if (!IsIntegralType(logicalValueType) && !IsFloatingPointType(logicalValueType)) {
            return nullptr;
        }
        auto logicalType = AggregateStateLogicalType(*aggregateFunction, std::move(logicalArgumentType));
        if (logicalTypeHint && *logicalTypeHint != *logicalType) {
            THROW_ERROR_EXCEPTION("Cannot write ClickHouse aggregate state %Qv as YT type %Qv",
                dataType->getName(),
                *logicalTypeHint);
        }
        switch (argumentType->getTypeId()) {
            #define CASE(typeId) \
                case DB::TypeIndex::typeId: \
                    return CreateNumericAggregateStateConverter<DB::typeId>(dataType, *function, *aggregateFunction, std::move(logicalType));

            CASE(Int8)
            CASE(Int16)
            CASE(Int32)
            CASE(Int64)
            CASE(UInt8)
            CASE(UInt16)
            CASE(UInt32)
            CASE(UInt64)
            CASE(Float32)
            CASE(Float64)

            #undef CASE

            default:
                return nullptr;
        }
    }

    TConverterPtr CreateConverter(const DB::DataTypePtr& dataType, const TLogicalTypePtr& logicalTypeHint) const
    {
        // TODO(ivanzhukov): fully support logicalTypeHint in all converters
        if (logicalTypeHint && logicalTypeHint->GetMetatype() == ELogicalMetatype::Tagged) {
            return CreateConverter(dataType, logicalTypeHint->AsTaggedTypeRef().GetElement());
        }

        switch (dataType->getTypeId()) {
            case DB::TypeIndex::Int8:
            case DB::TypeIndex::Int16:
            case DB::TypeIndex::Int32:
            case DB::TypeIndex::Int64:
            case DB::TypeIndex::UInt8:
            case DB::TypeIndex::UInt16:
            case DB::TypeIndex::UInt32:
            case DB::TypeIndex::UInt64:
            case DB::TypeIndex::Float32:
            case DB::TypeIndex::Float64:
            case DB::TypeIndex::String:
            case DB::TypeIndex::Date:
            case DB::TypeIndex::Date32:
            case DB::TypeIndex::DateTime:
            case DB::TypeIndex::DateTime64:
            case DB::TypeIndex::Interval:
                return CreateSimpleValueConverter(dataType, logicalTypeHint);
            case DB::TypeIndex::Nullable:
                return CreateNullableConverter(dataType, logicalTypeHint);
            case DB::TypeIndex::Array:
                return CreateArrayConverter(dataType, logicalTypeHint);
            case DB::TypeIndex::Tuple:
                return logicalTypeHint && IsTzOrOptionalTzType(logicalTypeHint, /*checkForOptional*/ true)
                    ? CreateTzTupleConverter(dataType, logicalTypeHint)
                    : CreateTupleConverter(dataType, logicalTypeHint);
            case DB::TypeIndex::Decimal32:
            case DB::TypeIndex::Decimal64:
            case DB::TypeIndex::Decimal128:
            case DB::TypeIndex::Decimal256:
                return CreateDecimalConverter(dataType, logicalTypeHint);
            case DB::TypeIndex::Enum8:
            case DB::TypeIndex::Enum16:
                return CreateEnumConverter(dataType, logicalTypeHint);
            case DB::TypeIndex::IPv4:
            case DB::TypeIndex::IPv6:
                return CreateIPAddressConverter(dataType, logicalTypeHint);
            case DB::TypeIndex::LowCardinality:
                return CreateLowCardinalityConverter(dataType, logicalTypeHint);
            case DB::TypeIndex::Map:
                return CreateMapConverter(dataType, logicalTypeHint);
            case DB::TypeIndex::AggregateFunction:
                if (auto converter = CreateMinMaxAggregateStateConverter(dataType, logicalTypeHint)) {
                    return converter;
                }
                if (auto converter = CreateSumAvgAggregateStateConverter(dataType, logicalTypeHint)) {
                    return converter;
                }
                [[fallthrough]];
            default:
                if (Settings_->Composite->ConvertUnsupportedTypesToString) {
                    return CreateUnsupportedTypesToStringConverter(dataType, logicalTypeHint);
                } else {
                    THROW_ERROR_EXCEPTION(
                        "Conversion of ClickHouse type %Qv to YT type system is not supported",
                        DataType_->getName());
                }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

TCHToYTConverter::TCHToYTConverter(
    DB::DataTypePtr dataType,
    TConversionSettingsPtr settings,
    NTableClient::TLogicalTypePtr logicalTypeHint)
    : Impl_(
        std::make_unique<TImpl>(
            std::move(dataType),
            std::move(logicalTypeHint),
            std::move(settings)))
{ }

TLogicalTypePtr TCHToYTConverter::GetLogicalType() const
{
    return Impl_->GetLogicalType();
}

TUnversionedValueRange TCHToYTConverter::ConvertColumnToUnversionedValues(
    const DB::ColumnPtr& column)
{
    return Impl_->ConvertColumnToUnversionedValues(column);
}

TCHToYTConverter::~TCHToYTConverter() = default;

TCHToYTConverter::TCHToYTConverter(
    TCHToYTConverter&& other)
    : Impl_(std::move(other.Impl_))
{ }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
