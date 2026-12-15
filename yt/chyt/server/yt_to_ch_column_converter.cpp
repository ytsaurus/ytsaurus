#include "yt_to_ch_column_converter.h"

#include "config.h"
#include "columnar_conversion.h"
#include "custom_data_types.h"
#include "helpers.h"

#include <yt/yt/client/complex_types/check_type_compatibility.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/logical_type.h>

#include <yt/yt/library/clickhouse_functions/unescaped_yson.h>

#include <yt/yt/library/decimal/decimal.h>

#include <yt/yt/core/yson/pull_parser.h>
#include <yt/yt/core/yson/writer.h>
#include <yt/yt/core/yson/token_writer.h>

#include <AggregateFunctions/AggregateFunctionAvg.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionSum.h>

#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Columns/IColumn.h>

#include <Common/Arena.h>
#include <Common/IntervalKind.h>

#include <Core/Types.h>

#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeNumberBase.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>

#include <library/cpp/iterator/functools.h>

#include <memory>
#include <optional>

namespace NYT::NClickHouseServer {

using namespace NDecimal;
using namespace NTableClient;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

template <typename... TArgs>
[[noreturn]] void ThrowConversionError(const TComplexTypeFieldDescriptor& descriptor, TFormatString<TArgs...> format, TArgs&&... args)
{
    THROW_ERROR_EXCEPTION(
        "Error converting %Qv of type %Qv to ClickHouse",
        descriptor.GetDescription(),
        *descriptor.GetType())
            .With(TError(format, std::forward<TArgs>(args)...));
}

//! Perform assignment column = newColumn also checking that new column is similar
//! to the original one in terms of data types. This helper is useful when conversion
//! deals with native YT columns, in which case columnar conversion methods create columns
//! by their own. We want to make sure that no type mismatch happens.
template <class TMutableColumnPtr>
void ReplaceColumnTypeChecked(TMutableColumnPtr& column, TMutableColumnPtr newColumn)
{
    YT_VERIFY(column);
    YT_VERIFY(column->structureEquals(*column));
    column.swap(newColumn);
}

////////////////////////////////////////////////////////////////////////////////

// Anonymous namespace prevents ODR violation between CH->YT and YT->CH internal
// implementation classes.
namespace {

////////////////////////////////////////////////////////////////////////////////

//! Node in the conversion tree-like structure. Child nodes are saved by
//! std::unique_ptr<IConverter> in member fields of particular implementations.
struct IConverter
{
    virtual void InitColumn() = 0;

    //! Consume single value expressed by YSON stream.
    virtual void ConsumeYson(TYsonPullParserCursor* cursor) = 0;
    //! Consume a batch of values represented by unversioned values.
    virtual void ConsumeUnversionedValues(TUnversionedValueRange values) = 0;
    //! Consume given number of nulls.
    virtual void ConsumeNulls(int count) = 0;
    //! Consume native YT column.
    virtual void ConsumeYtColumn(const IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> /*filterHint*/) = 0;

    virtual DB::ColumnPtr FlushColumn() = 0;
    virtual DB::DataTypePtr GetDataType() const = 0;
    virtual ~IConverter() = default;
};

using IConverterPtr = std::unique_ptr<IConverter>;

////////////////////////////////////////////////////////////////////////////////

//! This base implements ConsumeUnversionedValues and ConsumeYtColumn by assuming
//! that column consists of YSON strings and passing them to ConsumeYson (or ConsumeNull).
//!
//! Prerequisites:
//! - any value passed to ConsumeUnversionedValues should be Null, Any or Composite;
//! - any column passed to ConsumeYtColumn should be a string column containing valid YSONs.
class TYsonExtractingConverterBase
    : public IConverter
{
public:
    void ConsumeUnversionedValues(TUnversionedValueRange values) override
    {
        // NB: ConsumeYson leads to at least one virtual call per-value, so iterating
        // over all unversioned values is justified here.
        for (const auto& value : values) {
            YT_VERIFY(DispatchUnversionedValue(value));
        }
    }

    void ConsumeYtColumn(const IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> filterHint) override
    {
        // TODO(max42): this may be done without full column materialization.

        auto stringColumn = ConvertStringLikeYTColumnToCHColumn(column, filterHint);
        for (int index = 0; index < std::ssize(*stringColumn); ++index) {
            auto data = static_cast<std::string_view>(stringColumn->getDataAt(index));
            if (data.size() == 0) {
                ConsumeNulls(1);
            } else {
                TMemoryInput in(data);
                TYsonPullParser parser(&in, EYsonType::Node);
                TYsonPullParserCursor cursor(&parser);
                ConsumeYson(&cursor);
            }
        }
    }

private:
    bool DispatchUnversionedValue(TUnversionedValue value)
    {
        switch (value.Type) {
            case EValueType::Null:
                ConsumeNulls(1);
                return true;
            case EValueType::Any:
            case EValueType::Composite: {
                TMemoryInput in(value.Data.String, value.Length);
                TYsonPullParser parser(&in, EYsonType::Node);
                TYsonPullParserCursor cursor(&parser);
                ConsumeYson(&cursor);
                return true;
            }
            default:
                return false;
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TRawYsonToStringConverter
    : public TYsonExtractingConverterBase
{
public:
    TRawYsonToStringConverter(const TComplexTypeFieldDescriptor& /*descriptor*/, const TConversionSettingsPtr& settings)
        : Settings_(settings)
        , YsonOutput_(YsonBuffer_)
        , YsonWriter_(&YsonOutput_, settings->Composite->DefaultYsonFormat)
    { }

    void InitColumn() override
    {
        Column_ = DB::ColumnString::create();
    }

    void ConsumeYson(TYsonPullParserCursor* cursor) override
    {
        cursor->TransferComplexValue(&YsonWriter_);

        PushValueFromWriter();
    }

    void ConsumeNulls(int count) override
    {
        // If somebody called ConsumeNulls() here, we are probably inside Nullable
        // column, so the exact value here does not matter.
        Column_->insertManyDefaults(count);
    }

    void ConsumeUnversionedValues(TUnversionedValueRange values) override
    {
        for (const auto& value : values) {
            UnversionedValueToYson(value, &YsonWriter_);
            PushValueFromWriter();
        }
    }

    DB::ColumnPtr FlushColumn() override
    {
        return std::move(Column_);
    }

    DB::DataTypePtr GetDataType() const override
    {
        return std::make_shared<DB::DataTypeString>();
    }

    void ConsumeYtColumn(const IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> filterHint) override
    {
        // This is the outermost converter.
        // Input column may be of concrete type in case of any upcast, so we may need to
        // perform additional serialization to YSON.

        auto v1Type = CastToV1Type(column.Type).first;

        // TODO(max42): it is possible to eliminate intermediate column at all,
        // but I am too lazy to rewrite babenko@'s code at this moment.
        DB::MutableColumnPtr intermediateColumn;
        switch (v1Type) {
            case ESimpleLogicalValueType::Any:
                if (Settings_->Composite->DefaultYsonFormat == EExtendedYsonFormat::Binary) {
                    ReplaceColumnTypeChecked(Column_, ConvertStringLikeYTColumnToCHColumn(column, filterHint));
                } else {
                    TYsonExtractingConverterBase::ConsumeYtColumn(column, filterHint);
                }
                return;
            case ESimpleLogicalValueType::Uuid:
                if (!column.Values) {
                    ConsumeNulls(column.ValueCount);
                    return;
                }
                VisitNullableStringLikeYTColumnValues(column, filterHint, [this] (std::optional<TStringBuf> value) {
                    if (value) {
                        YsonWriter_.OnStringScalar(*value);
                    } else {
                        YsonWriter_.OnEntity();
                    }
                    PushValueFromWriter();
                });
                return;
            case ESimpleLogicalValueType::String:
            case ESimpleLogicalValueType::Utf8:
            case ESimpleLogicalValueType::Json:
                intermediateColumn = ConvertStringLikeYTColumnToCHColumn(column, filterHint);
                break;
            case ESimpleLogicalValueType::Int8:
            case ESimpleLogicalValueType::Int16:
            case ESimpleLogicalValueType::Int32:
            case ESimpleLogicalValueType::Int64:
            case ESimpleLogicalValueType::Uint8:
            case ESimpleLogicalValueType::Uint16:
            case ESimpleLogicalValueType::Uint32:
            case ESimpleLogicalValueType::Uint64:
            case ESimpleLogicalValueType::Date:
            case ESimpleLogicalValueType::Date32:
            case ESimpleLogicalValueType::Datetime:
            case ESimpleLogicalValueType::Datetime64:
            case ESimpleLogicalValueType::Timestamp:
            case ESimpleLogicalValueType::Timestamp64:
            case ESimpleLogicalValueType::Interval:
            case ESimpleLogicalValueType::Interval64:
                intermediateColumn = ConvertIntegerYTColumnToCHColumn(column, v1Type);
                break;
            case ESimpleLogicalValueType::Boolean:
                intermediateColumn = ConvertBooleanYTColumnToCHColumn(column);
                break;
            case ESimpleLogicalValueType::Double:
                intermediateColumn = ConvertDoubleYTColumnToCHColumn(column);
                break;
            case ESimpleLogicalValueType::Float:
                intermediateColumn = ConvertFloatYTColumnToCHColumn(column);
                break;
            case ESimpleLogicalValueType::Null:
            case ESimpleLogicalValueType::Void:
                intermediateColumn = ConvertNullYTColumnToCHColumn(column);
                break;
            default:
                THROW_ERROR_EXCEPTION("Cannot represent simple logical type %Qlv", v1Type);
        }

        ReplaceColumnTypeChecked(Column_, ConvertCHColumnToAny(
            *intermediateColumn,
            v1Type,
            Settings_->Composite->DefaultYsonFormat));
    }

private:
    DB::ColumnString::MutablePtr Column_;
    TConversionSettingsPtr Settings_;
    TString YsonBuffer_;
    TStringOutput YsonOutput_;
    TExtendedYsonWriter YsonWriter_;

    void PushValueFromWriter()
    {
        auto& offsets = Column_->getOffsets();
        auto& chars = Column_->getChars();

        YsonWriter_.Flush();
        chars.insert(chars.end(), YsonBuffer_.begin(), YsonBuffer_.end());
        chars.push_back('\x0');
        offsets.push_back(chars.size());
        YsonBuffer_.clear();
    }
};

////////////////////////////////////////////////////////////////////////////////

template <class TColumn>
class TScalarColumnDestination
{
public:
    static constexpr bool IsAggregateState = false;

    explicit TScalarColumnDestination(DB::DataTypePtr dataType)
        : DataType_(std::move(dataType))
    { }

    void InitColumn()
    {
        Column_ = DataType_->createColumn();
        UpdateValueColumn();
    }

    template <class TValue>
    void AppendValue(TValue value)
    {
        ValueColumn_->insertValue(value);
    }

    void AppendString(TStringBuf value)
    {
        ValueColumn_->insertData(value.data(), value.size());
    }

    void AppendDefault()
    {
        ValueColumn_->insertDefault();
    }

    void AppendDefaults(int count)
    {
        Column_->insertManyDefaults(count);
    }

    void ReplaceColumn(DB::MutableColumnPtr column)
    {
        ReplaceColumnTypeChecked(Column_, std::move(column));
        UpdateValueColumn();
    }

    DB::ColumnPtr FlushColumn()
    {
        ValueColumn_ = nullptr;
        return std::move(Column_);
    }

    DB::DataTypePtr GetDataType() const
    {
        return DataType_;
    }

private:
    const DB::DataTypePtr DataType_;

    DB::MutableColumnPtr Column_;
    TColumn* ValueColumn_ = nullptr;

    void UpdateValueColumn()
    {
        ValueColumn_ = static_cast<TColumn*>(Column_.get());
    }
};

////////////////////////////////////////////////////////////////////////////////

using TAggregateStateDataTypePtr = std::shared_ptr<const DB::DataTypeAggregateFunction>;

class TAggregateStateDestinationBase
{
public:
    static constexpr bool IsAggregateState = true;

    explicit TAggregateStateDestinationBase(TAggregateStateDataTypePtr dataType)
        : DataType_(std::move(dataType))
        , Function_(DataType_->getFunction())
    { }

    void InitColumn()
    {
        Column_ = DB::ColumnAggregateFunction::create(Function_, DataType_->getVersion());
    }

    void AppendDefault()
    {
        Column_->insertDefault();
    }

    void AppendDefaults(int count)
    {
        Column_->insertManyDefaults(count);
    }

    void Reserve(i64 count)
    {
        Column_->getData().reserve(Column_->size() + count);
    }

    DB::ColumnPtr FlushColumn()
    {
        return std::move(Column_);
    }

    DB::DataTypePtr GetDataType() const
    {
        return DataType_;
    }

protected:
    const TAggregateStateDataTypePtr DataType_;
    const DB::AggregateFunctionPtr Function_;

    DB::ColumnAggregateFunction::MutablePtr Column_;
};

template <class TColumn>
class TAggregateStateDestination
    : public TAggregateStateDestinationBase
{
public:
    explicit TAggregateStateDestination(TAggregateStateDataTypePtr dataType)
        : TAggregateStateDestinationBase(std::move(dataType))
        , Add_(Function_->getAddressOfAddFunction())
    { }

    void InitColumn()
    {
        TAggregateStateDestinationBase::InitColumn();
        if constexpr (!std::is_same_v<TColumn, DB::ColumnNothing>) {
            ArgumentColumn_ = DataType_->getArgumentsDataTypes().front()->createColumn();
            ValueColumn_ = static_cast<TColumn*>(ArgumentColumn_.get());
            if constexpr (!std::is_same_v<TColumn, DB::ColumnString>) {
                ValueColumn_->insertDefault();
            }
        }
    }

    template <class TValue>
    void AppendValue(TValue value)
    {
        ValueColumn_->getData()[0] = static_cast<typename TColumn::ValueType>(value);
        AppendState();
    }

    void AppendString(TStringBuf value)
    {
        ValueColumn_->insertData(value.data(), value.size());
        AppendState();
        ValueColumn_->popBack(/*n*/ 1);
    }

private:
    const DB::IAggregateFunction::AddFunc Add_;

    DB::MutableColumnPtr ArgumentColumn_;
    TColumn* ValueColumn_ = nullptr;

    void AppendState()
    {
        Column_->insertDefault();
        const DB::IColumn* arguments[] = {ValueColumn_};
        Add_(Function_.get(), Column_->getData().back(), arguments, /*row_num*/ 0, &Column_->createOrGetArena());
    }
};

////////////////////////////////////////////////////////////////////////////////

template <class TState>
class TDirectAggregateStateDestination
    : public TAggregateStateDestinationBase
{
public:
    using TAggregateStateDestinationBase::TAggregateStateDestinationBase;

    void InitColumn()
    {
        TAggregateStateDestinationBase::InitColumn();
        Arena_ = &Column_->createOrGetArena();
        RemainingSlots_ = 0;
    }

    void Reserve(i64 count)
    {
        TAggregateStateDestinationBase::Reserve(count);
        if (count > 0) {
            NextSlot_ = Arena_->alignedAlloc(sizeof(TState) * count, alignof(TState));
            RemainingSlots_ = count;
        }
    }

    void AppendState(TState state)
    {
        static_assert(std::is_trivially_copyable_v<TState>);
        TState* storage;
        if (RemainingSlots_ > 0) {
            storage = reinterpret_cast<TState*>(NextSlot_);
            NextSlot_ += sizeof(TState);
            --RemainingSlots_;
        } else {
            storage = Arena_->alloc<TState>();
        }
        // The converter factory verifies the concrete ClickHouse function before we construct its state.
        auto* place = std::construct_at(storage, state);
        Column_->getData().push_back(reinterpret_cast<DB::AggregateDataPtr>(place));
    }

    void AppendDefault()
    {
        AppendState({});
    }

    void AppendDefaults(int count)
    {
        for (int index = 0; index < count; ++index) {
            AppendDefault();
        }
    }

private:
    DB::Arena* Arena_ = nullptr;
    char* NextSlot_ = nullptr;
    i64 RemainingSlots_ = 0;
};

template <class TValue>
class TSumStateDestination
    : public TDirectAggregateStateDestination<DB::AggregateFunctionSumData<TValue>>
{
public:
    using TDirectAggregateStateDestination<DB::AggregateFunctionSumData<TValue>>::TDirectAggregateStateDestination;

    void AppendValue(TValue value)
    {
        this->AppendState({.sum = value});
    }
};

template <class TValue>
class TAvgStateConverter
    : public IConverter
{
public:
    explicit TAvgStateConverter(TAggregateStateDataTypePtr dataType)
        : Destination_(std::move(dataType))
    { }

    void InitColumn() override
    {
        Destination_.InitColumn();
    }

    void ConsumeNulls(int count) override
    {
        Destination_.AppendDefaults(count);
    }

    void ConsumeYson(TYsonPullParserCursor* cursor) override
    {
        if (cursor->GetCurrent().GetType() == EYsonItemType::EntityValue) {
            Destination_.AppendDefault();
            cursor->Next();
            return;
        }

        EnsureYsonToken("average aggregate state", *cursor, EYsonItemType::BeginList);
        cursor->Next();
        auto sum = [&] () -> TValue {
            if constexpr (std::is_same_v<TValue, DB::Int64>) {
                EnsureYsonToken("average aggregate state sum", *cursor, EYsonItemType::Int64Value);
                return cursor->GetCurrent().UncheckedAsInt64();
            } else if constexpr (std::is_same_v<TValue, DB::UInt64>) {
                EnsureYsonToken("average aggregate state sum", *cursor, EYsonItemType::Uint64Value);
                return cursor->GetCurrent().UncheckedAsUint64();
            } else {
                EnsureYsonToken("average aggregate state sum", *cursor, EYsonItemType::DoubleValue);
                return cursor->GetCurrent().UncheckedAsDouble();
            }
        }();
        cursor->Next();
        EnsureYsonToken("average aggregate state count", *cursor, EYsonItemType::Int64Value);
        auto count = cursor->GetCurrent().UncheckedAsInt64();
        cursor->Next();
        EnsureYsonToken("average aggregate state", *cursor, EYsonItemType::EndList);
        cursor->Next();

        AppendState(sum, count);
    }

    void ConsumeUnversionedValues(TUnversionedValueRange values) override
    {
        Destination_.Reserve(std::ssize(values));
        for (const auto& value : values) {
            if (value.Type == EValueType::Null) {
                Destination_.AppendDefault();
            } else {
                YT_VERIFY(value.Type == EValueType::Composite || value.Type == EValueType::Any);
                ConsumeSerializedState(TStringBuf(value.Data.String, value.Length));
            }
        }
    }

    void ConsumeYtColumn(const IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> filterHint) override
    {
        Destination_.Reserve(column.ValueCount);
        if (!column.Values) {
            Destination_.AppendDefaults(column.ValueCount);
            return;
        }

        VisitNullableStringLikeYTColumnValues(column, filterHint, [&] (std::optional<TStringBuf> value) {
            if (value) {
                ConsumeSerializedState(*value);
            } else {
                Destination_.AppendDefault();
            }
        });
    }

    DB::ColumnPtr FlushColumn() override
    {
        return Destination_.FlushColumn();
    }

    DB::DataTypePtr GetDataType() const override
    {
        return Destination_.GetDataType();
    }

private:
    TDirectAggregateStateDestination<DB::AvgFraction<TValue, DB::UInt64>> Destination_;

    void AppendState(TValue sum, i64 count)
    {
        if (count < 0) {
            THROW_ERROR_EXCEPTION("Average aggregate state count %v is negative", count);
        }
        Destination_.AppendState({.numerator = sum, .denominator = static_cast<ui64>(count)});
    }

    void ConsumeSerializedState(TStringBuf value)
    {
        TMemoryInput input(value);
        TYsonPullParser parser(&input, EYsonType::Node);
        if (parser.ParseOptionalBeginList()) {
            TValue sum;
            if constexpr (std::is_same_v<TValue, DB::Int64>) {
                sum = parser.ParseInt64();
            } else if constexpr (std::is_same_v<TValue, DB::UInt64>) {
                sum = parser.ParseUint64();
            } else {
                sum = parser.ParseDouble();
            }
            auto count = parser.ParseInt64();
            parser.ParseEndList();
            AppendState(sum, count);
        } else {
            Destination_.AppendDefault();
        }
        YT_VERIFY(parser.Next().IsEndOfStream());
    }
};

////////////////////////////////////////////////////////////////////////////////

template <ESimpleLogicalValueType LogicalType, class TDestination>
class TSimpleValueConverter
    : public IConverter
{
public:
    explicit TSimpleValueConverter(TDestination destination)
        : Destination_(std::move(destination))
    { }

    void InitColumn() override
    {
        Destination_.InitColumn();
    }

    void ConsumeYson(TYsonPullParserCursor* cursor) override
    {
        auto ysonItem = cursor->GetCurrent();

        if constexpr (TDestination::IsAggregateState) {
            if (ysonItem.GetType() == EYsonItemType::EntityValue) {
                Destination_.AppendDefault();
                cursor->Next();
                return;
            }
            if constexpr (LogicalType == ESimpleLogicalValueType::Void) {
                YT_VERIFY(ysonItem.GetType() == EYsonItemType::BeginList);
                cursor->Next();
                YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::EntityValue);
                cursor->Next();
                YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::EndList);
                Destination_.AppendDefault();
                cursor->Next();
                return;
            }

            if constexpr (IsSignedIntegerType) {
                EnsureYsonToken("numeric aggregate state", *cursor, EYsonItemType::Int64Value);
            } else if constexpr (IsUnsignedIntegerType) {
                EnsureYsonToken("numeric aggregate state", *cursor, EYsonItemType::Uint64Value);
            } else if constexpr (IsFloatingPointType) {
                EnsureYsonToken("numeric aggregate state", *cursor, EYsonItemType::DoubleValue);
            }
        }

        if constexpr (IsSignedIntegerType) {
            Destination_.AppendValue(ysonItem.UncheckedAsInt64());
        } else if constexpr (LogicalType == ESimpleLogicalValueType::Timestamp) {
            ui64 ytValue = ysonItem.UncheckedAsUint64();
            Destination_.AppendValue(static_cast<i64>(ytValue));
        } else if constexpr (IsUnsignedIntegerType) {
            Destination_.AppendValue(ysonItem.UncheckedAsUint64());
        } else if constexpr (IsFloatingPointType) {
            Destination_.AppendValue(ysonItem.UncheckedAsDouble());
        } else if constexpr (LogicalType == ESimpleLogicalValueType::Boolean) {
            Destination_.AppendValue(ysonItem.UncheckedAsBoolean());
        } else if constexpr (IsStringType) {
            Destination_.AppendString(ysonItem.UncheckedAsString());
        } else if constexpr (LogicalType == ESimpleLogicalValueType::Void) {
            YT_VERIFY(ysonItem.GetType() == EYsonItemType::EntityValue);
            Destination_.AppendDefault();
        } else if constexpr (IsTzType(LogicalType)) {
            Destination_.AppendValue(GetTimestampFromTzString<LogicalType>(ysonItem.UncheckedAsString()));
        } else {
            YT_ABORT();
        }
        cursor->Next();
    }

    void ConsumeUnversionedValues(TUnversionedValueRange values) override
    {
        if constexpr (TDestination::IsAggregateState) {
            Destination_.Reserve(std::ssize(values));
        }

        if constexpr (LogicalType == ESimpleLogicalValueType::Void) {
            Destination_.AppendDefaults(std::ssize(values));
            return;
        }

        for (const auto& value : values) {
            if (value.Type == EValueType::Null) {
                Destination_.AppendDefault();
            } else {
                YT_VERIFY(value.Type == GetPhysicalType(LogicalType));

                if constexpr (IsSignedIntegerType) {
                    Destination_.AppendValue(value.Data.Int64);
                } else if constexpr (LogicalType == ESimpleLogicalValueType::Timestamp) {
                    ui64 ytValue = value.Data.Uint64;
                    Destination_.AppendValue(static_cast<i64>(ytValue));
                } else if constexpr (IsUnsignedIntegerType) {
                    Destination_.AppendValue(value.Data.Uint64);
                } else if constexpr (IsFloatingPointType) {
                    Destination_.AppendValue(value.Data.Double);
                } else if constexpr (LogicalType == ESimpleLogicalValueType::Boolean) {
                    Destination_.AppendValue(value.Data.Boolean);
                } else if constexpr (IsStringType) {
                    Destination_.AppendString(TStringBuf(value.Data.String, value.Length));
                } else if constexpr (IsTzType(LogicalType)) {
                    Destination_.AppendValue(GetTimestampFromTzString<LogicalType>(std::string_view(value.Data.String, value.Length)));
                } else {
                    YT_ABORT();
                }
            }
        }
    }

    void ConsumeYtColumn(const IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> filterHint) override
    {
        if constexpr (TDestination::IsAggregateState) {
            ConsumeYtColumnIntoStates(column, filterHint);
        } else if constexpr (IsSignedIntegerType || IsUnsignedIntegerType) {
            Destination_.ReplaceColumn(ConvertIntegerYTColumnToCHColumn(column, LogicalType));
        } else if constexpr (LogicalType == ESimpleLogicalValueType::Float) {
            Destination_.ReplaceColumn(ConvertFloatYTColumnToCHColumn(column));
        } else if constexpr (LogicalType == ESimpleLogicalValueType::Double) {
            Destination_.ReplaceColumn(ConvertDoubleYTColumnToCHColumn(column));
        } else if constexpr (LogicalType == ESimpleLogicalValueType::Boolean) {
            Destination_.ReplaceColumn(ConvertBooleanYTColumnToCHColumn(column));
        } else if constexpr (IsStringType) {
            Destination_.ReplaceColumn(ConvertStringLikeYTColumnToCHColumn(column, filterHint));
        } else if constexpr (LogicalType == ESimpleLogicalValueType::Void) {
            // AssumeNothingColumn()->insertDefault(column);
        } else if constexpr (IsTzType(LogicalType)) {
            Destination_.ReplaceColumn(ConvertTzYTColumnToCHPlainColumn(column, filterHint, LogicalType));
        } else {
            YT_ABORT();
        }
    }

    void ConsumeNulls(int count) override
    {
        Destination_.AppendDefaults(count);
    }

    DB::ColumnPtr FlushColumn() override
    {
        return Destination_.FlushColumn();
    }

    DB::DataTypePtr GetDataType() const override
    {
        return Destination_.GetDataType();
    }

private:
    static constexpr bool IsSignedIntegerType =
        LogicalType == ESimpleLogicalValueType::Int8 ||
        LogicalType == ESimpleLogicalValueType::Int16 ||
        LogicalType == ESimpleLogicalValueType::Int32 ||
        LogicalType == ESimpleLogicalValueType::Int64 ||
        LogicalType == ESimpleLogicalValueType::Date32 ||
        LogicalType == ESimpleLogicalValueType::Datetime64 ||
        LogicalType == ESimpleLogicalValueType::Timestamp64 ||
        LogicalType == ESimpleLogicalValueType::Interval ||
        LogicalType == ESimpleLogicalValueType::Interval64;

    static constexpr bool IsUnsignedIntegerType =
        LogicalType == ESimpleLogicalValueType::Uint8 ||
        LogicalType == ESimpleLogicalValueType::Uint16 ||
        LogicalType == ESimpleLogicalValueType::Uint32 ||
        LogicalType == ESimpleLogicalValueType::Uint64 ||
        LogicalType == ESimpleLogicalValueType::Date ||
        LogicalType == ESimpleLogicalValueType::Datetime ||
        LogicalType == ESimpleLogicalValueType::Timestamp;

    static constexpr bool IsFloatingPointType =
        LogicalType == ESimpleLogicalValueType::Float ||
        LogicalType == ESimpleLogicalValueType::Double;

    static constexpr bool IsStringType =
        LogicalType == ESimpleLogicalValueType::String ||
        LogicalType == ESimpleLogicalValueType::Utf8 ||
        LogicalType == ESimpleLogicalValueType::Json;

    TDestination Destination_;

    void ConsumeYtColumnIntoStates(const IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> filterHint)
    {
        if (column.ValueCount == 0) {
            return;
        }
        Destination_.Reserve(column.ValueCount);

        if (!column.Values) {
            Destination_.AppendDefaults(column.ValueCount);
            return;
        }

        if constexpr (LogicalType == ESimpleLogicalValueType::Void) {
            Destination_.AppendDefaults(column.ValueCount);
        } else {
            auto consumeValue = [this] (auto value) {
                if (!value) {
                    Destination_.AppendDefault();
                } else if constexpr (IsTzType(LogicalType)) {
                    Destination_.AppendValue(GetTimestampFromTzString<LogicalType>(*value));
                } else if constexpr (IsStringType) {
                    Destination_.AppendString(*value);
                } else if constexpr (IsSignedIntegerType || LogicalType == ESimpleLogicalValueType::Timestamp) {
                    Destination_.AppendValue(static_cast<i64>(*value));
                } else {
                    Destination_.AppendValue(*value);
                }
            };

            if constexpr (IsStringType || IsTzType(LogicalType)) {
                VisitNullableStringLikeYTColumnValues(column, filterHint, consumeValue);
            } else if constexpr (IsSignedIntegerType || IsUnsignedIntegerType) {
                VisitNullableIntegerYTColumnValues(column, filterHint, consumeValue);
            } else if constexpr (LogicalType == ESimpleLogicalValueType::Boolean) {
                VisitNullableBooleanYTColumnValues(column, filterHint, consumeValue);
            } else if constexpr (LogicalType == ESimpleLogicalValueType::Float) {
                VisitNullableFloatYTColumnValues(column, filterHint, consumeValue);
            } else {
                static_assert(LogicalType == ESimpleLogicalValueType::Double);
                VisitNullableDoubleYTColumnValues(column, filterHint, consumeValue);
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

// NB: outermost optionals with a non-composite wire type use the V1 representation.
//
// For V1 optionals input unversioned values may be either of type T or of type Null.
// Input native YT columns will also be properly typed, i.e. input column will be of type T
// with null bitmap.
//
// For non-V1 optionals input unversioned values are always Any or Composite (shame on me,
// I still don't get the difference...). Similarly, input native YT columns will always be
// string columns. I am not sure if these string columns may provide non-trivial null bitmap,
// but that makes not much difference as our implementation is ready for that.
template <bool IsV1Optional, bool EnableComplexNullConverison>
class TOptionalConverter
    : public TYsonExtractingConverterBase
{
public:
    TOptionalConverter(IConverterPtr underlyingConverter, int nestingLevel)
        : UnderlyingConverter_(std::move(underlyingConverter))
        , NestingLevel_(nestingLevel)
    { }

    void InitColumn() override
    {
        UnderlyingConverter_->InitColumn();
        // Tuples and arrays cannot be inside Nullable() in ClickHouse.
        // Also note that all non-simple types are represented as tuples and arrays.
        // Both DB::makeNullable are silently returning original argument if they see
        // something that is already nullable.
        if (UnderlyingConverter_->GetDataType()->canBeInsideNullable()) {
            NullColumn_ = DB::ColumnVector<DB::UInt8>::create();
        }
    }

    void ConsumeYson(TYsonPullParserCursor* cursor) override
    {
        int outerOptionalsFound = 0;
        while (cursor->GetCurrent().GetType() == EYsonItemType::BeginList && outerOptionalsFound < NestingLevel_ - 1) {
            ++outerOptionalsFound;
            cursor->Next();
        }
        if (outerOptionalsFound < NestingLevel_ - 1) {
            // This have to be entity of some level.
            YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::EntityValue);
            ConsumeNulls(1);
            cursor->Next();
        } else {
            YT_VERIFY(outerOptionalsFound == NestingLevel_ - 1);
            // It may either be entity or a representation of underlying non-optional type.
            if (cursor->GetCurrent().GetType() == EYsonItemType::EntityValue) {
                ConsumeNulls(1);
                cursor->Next();
            } else {
                if (NullColumn_) {
                    NullColumn_->insertValue(0);
                }
                UnderlyingConverter_->ConsumeYson(cursor);
            }
        }
        while (outerOptionalsFound--) {
            YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::EndList);
            cursor->Next();
        }
    }

    void ConsumeUnversionedValues(TUnversionedValueRange values) override
    {
        if constexpr (IsV1Optional) {
            // V1 optional converter always faces either Null or underlying type.
            if (NullColumn_) {
                for (const auto& value : values) {
                    NullColumn_->insertValue(value.Type == EValueType::Null ? 1 : 0);
                }
            } else if constexpr (!EnableComplexNullConverison) {
                auto isNull = [] (const auto& value) { return value.Type == EValueType::Null; };
                if (std::any_of(values.begin(), values.end(), isNull)) {
                    ThrowComplexNullConversion();
                }
            }
            UnderlyingConverter_->ConsumeUnversionedValues(values);
        } else {
            // Non-v1 optional always deals with Any/Composite. We may safely assert that.
            // Also, making a virtual call per value is OK in this case.
            TYsonExtractingConverterBase::ConsumeUnversionedValues(values);
        }
    }

    void ConsumeNulls(int count) override
    {
        if (NullColumn_) {
            NullColumn_->getData().resize_fill(NullColumn_->size() + count, 1);
        } else if constexpr (!EnableComplexNullConverison) {
            ThrowComplexNullConversion();
        }
        UnderlyingConverter_->ConsumeNulls(count);
    }

    void ConsumeYtColumn(const IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> filterHint) override
    {
        if (!column.Values) {
            // Column of type Null or Void.
            ConsumeNulls(column.ValueCount);
        } else if constexpr (IsV1Optional) {
            auto bytemap = BuildNullBytemapForCHColumn(column);
            if (NullColumn_) {
                ReplaceColumnTypeChecked(NullColumn_, std::move(bytemap));
            } else if constexpr (!EnableComplexNullConverison) {
                auto isNull = [] (const auto& value) { return value == 0; };
                if (std::any_of(bytemap->getData().begin(), bytemap->getData().end(), isNull)) {
                    ThrowComplexNullConversion();
                }
            }

            UnderlyingConverter_->ConsumeYtColumn(column, filterHint);
        } else {
            TYsonExtractingConverterBase::ConsumeYtColumn(column, filterHint);
        }
    }

    DB::ColumnPtr FlushColumn() override
    {
        auto underlyingColumn = UnderlyingConverter_->FlushColumn();

        if (NullColumn_) {
            // Pass ownership to ColumnNullable and make sure it won't be COWed.
            DB::ColumnVector<DB::UInt8>::Ptr nullColumn = std::move(NullColumn_);
            YT_VERIFY(nullColumn->use_count() == 1);
            return DB::ColumnNullable::create(underlyingColumn, nullColumn);
        } else {
            return underlyingColumn;
        }
    }

    DB::DataTypePtr GetDataType() const override
    {
        if (UnderlyingConverter_->GetDataType()->canBeInsideNullable()) {
            return std::make_shared<DB::DataTypeNullable>(UnderlyingConverter_->GetDataType());
        } else {
            return UnderlyingConverter_->GetDataType();
        }
    }

private:
    const IConverterPtr UnderlyingConverter_;
    int NestingLevel_;
    DB::ColumnVector<DB::UInt8>::MutablePtr NullColumn_;

    void ThrowComplexNullConversion() const
    {
        THROW_ERROR_EXCEPTION("ClickHouse does not support nullable arrays and complex structures, conversion is disabled");
    }
};

////////////////////////////////////////////////////////////////////////////////

class TListConverter
    : public TYsonExtractingConverterBase
{
public:
    TListConverter(IConverterPtr underlyingConverter)
        : UnderlyingConverter_(std::move(underlyingConverter))
    { }

    void InitColumn() override
    {
        ItemCount_ = 0;
        UnderlyingConverter_->InitColumn();
        ColumnOffsets_ = DB::ColumnVector<ui64>::create();
    }

    void ConsumeYson(TYsonPullParserCursor* cursor) override
    {
        YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::BeginList);
        cursor->Next();

        while (cursor->GetCurrent().GetType() != EYsonItemType::EndList && cursor->GetCurrent().GetType() != EYsonItemType::EndOfStream) {
            UnderlyingConverter_->ConsumeYson(cursor);
            ++ItemCount_;
        }

        YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::EndList);
        cursor->Next();

        ColumnOffsets_->insertValue(ItemCount_);
    }

    void ConsumeNulls(int count) override
    {
        // Null is represented as an empty array.

        // TODO(max42): there is no efficient (in terms of virtual calls) way
        // of inserting same value many times to the column. Introduce it.
        for (int index = 0; index < count; ++index) {
            ColumnOffsets_->insertValue(ItemCount_);
        }
    }

    DB::ColumnPtr FlushColumn() override
    {
        DB::ColumnVector<ui64>::Ptr columnOffsets = std::move(ColumnOffsets_);
        return DB::ColumnArray::create(UnderlyingConverter_->FlushColumn(), columnOffsets);
    }

    DB::DataTypePtr GetDataType() const override
    {
        return std::make_shared<DB::DataTypeArray>(UnderlyingConverter_->GetDataType());
    }

private:
    IConverterPtr UnderlyingConverter_;
    DB::ColumnVector<ui64>::MutablePtr ColumnOffsets_;
    ui64 ItemCount_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TDictConverter
    : public TYsonExtractingConverterBase
{
public:
    TDictConverter(IConverterPtr keyConverter, IConverterPtr valueConverter)
        : KeyConverter_(std::move(keyConverter))
        , ValueConverter_(std::move(valueConverter))
        , ConvertToMap_(DB::DataTypeMap::isValidKeyType(KeyConverter_->GetDataType()))
    { }

    void InitColumn() override
    {
        ItemCount_ = 0;
        KeyConverter_->InitColumn();
        ValueConverter_->InitColumn();
        ColumnOffsets_ = DB::ColumnVector<ui64>::create();
    }

    void ConsumeYson(TYsonPullParserCursor* cursor) override
    {
        YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::BeginList);
        cursor->Next();

        while (cursor->GetCurrent().GetType() != EYsonItemType::EndList && cursor->GetCurrent().GetType() != EYsonItemType::EndOfStream) {
            YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::BeginList);
            cursor->Next();
            KeyConverter_->ConsumeYson(cursor);
            ValueConverter_->ConsumeYson(cursor);
            YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::EndList);
            cursor->Next();
            ++ItemCount_;
        }

        YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::EndList);
        cursor->Next();

        ColumnOffsets_->insertValue(ItemCount_);
    }

    void ConsumeNulls(int count) override
    {
        // Null is represented as an empty array.

        // TODO(max42): there is no efficient (in terms of virtual calls) way
        // of inserting same value many times to the column. Introduce it.
        for (int index = 0; index < count; ++index) {
            ColumnOffsets_->insertValue(ItemCount_);
        }
    }

    DB::ColumnPtr FlushColumn() override
    {
        DB::ColumnVector<ui64>::Ptr columnOffsets = std::move(ColumnOffsets_);
        auto keyColumn = KeyConverter_->FlushColumn()->assumeMutable();
        auto valueColumn = ValueConverter_->FlushColumn()->assumeMutable();
        std::vector<DB::IColumn::MutablePtr> columns;
        columns.emplace_back(std::move(keyColumn));
        columns.emplace_back(std::move(valueColumn));
        auto columnTuple = DB::ColumnTuple::create(std::move(columns));
        auto columnArray = DB::ColumnArray::create(std::move(columnTuple), columnOffsets);

        if (ConvertToMap_) {
            return DB::ColumnMap::create(std::move(columnArray));
        } else {
            return columnArray;
        }
    }

    DB::DataTypePtr GetDataType() const override
    {
        auto tupleDataType = std::make_shared<DB::DataTypeTuple>(
            std::vector<DB::DataTypePtr>{KeyConverter_->GetDataType(), ValueConverter_->GetDataType()},
            std::vector<std::string>{"keys", "values"});
        auto nestedDataType = std::make_shared<DB::DataTypeArray>(std::move(tupleDataType));

        if (ConvertToMap_) {
            return std::make_shared<DB::DataTypeMap>(std::move(nestedDataType));
        } else {
            return nestedDataType;
        }
    }

private:
    IConverterPtr KeyConverter_;
    IConverterPtr ValueConverter_;
    DB::ColumnVector<ui64>::MutablePtr ColumnOffsets_;
    bool ConvertToMap_;
    ui64 ItemCount_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TTupleConverter
    : public TYsonExtractingConverterBase
{
public:
    TTupleConverter(std::vector<IConverterPtr> itemConverters)
        : ItemConverters_(std::move(itemConverters))
    { }

    void InitColumn() override
    {
        for (const auto& itemConverter : ItemConverters_) {
            itemConverter->InitColumn();
        }
    }

    void ConsumeYson(TYsonPullParserCursor* cursor) override
    {
        YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::BeginList);
        cursor->Next();

        for (const auto& itemConverter : ItemConverters_) {
            itemConverter->ConsumeYson(cursor);
        }

        YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::EndList);
        cursor->Next();
    }

    void ConsumeNulls(int count) override
    {
        // Null is represented as a tuple of defaults.
        for (const auto& itemConverter : ItemConverters_) {
            itemConverter->ConsumeNulls(count);
        }
    }

    DB::ColumnPtr FlushColumn() override
    {
        std::vector<DB::IColumn::MutablePtr> underlyingColumns;

        for (const auto& itemConverter : ItemConverters_) {
            underlyingColumns.emplace_back(itemConverter->FlushColumn()->assumeMutable());
        }
        return DB::ColumnTuple::create(std::move(underlyingColumns));
    }

    DB::DataTypePtr GetDataType() const override
    {
        std::vector<DB::DataTypePtr> dataTypes;
        for (const auto& itemConverter : ItemConverters_) {
            dataTypes.emplace_back(itemConverter->GetDataType());
        }
        return std::make_shared<DB::DataTypeTuple>(dataTypes);
    }

private:
    std::vector<IConverterPtr> ItemConverters_;
};

////////////////////////////////////////////////////////////////////////////////

template <ESimpleLogicalValueType LogicalType, class TColumn, bool isNullable = false>
class TTzColumnToTupleConverter
    : public TYsonExtractingConverterBase
{
public:
    explicit TTzColumnToTupleConverter(DB::DataTypePtr dataType)
        : ValueDataType_{std::move(dataType)}
        , TzDataType_{std::make_shared<DB::DataTypeUInt16>()}
    { }

    void InitColumn() override
    {
        ValueColumn_ = ValueDataType_->createColumn();
        ValueData_ = static_cast<TColumn*>(ValueColumn_.get());
        TzColumn_ = TzDataType_->createColumn();
        TzData_ = static_cast<DB::ColumnVector<DB::UInt16>*>(TzColumn_.get());
        if constexpr (isNullable) {
            NullColumn_ = DB::ColumnVector<DB::UInt8>::create();
        }
    }

    void ConsumeYson(TYsonPullParserCursor* cursor) override
    {
        if constexpr (isNullable) {
            if (cursor->GetCurrent().GetType() == EYsonItemType::EntityValue) {
                ConsumeNulls(1);
                cursor->Next();
                return;
            } else {
                NullColumn_->insertValue(0);
            }
        }

        auto ysonItem = cursor->GetCurrent();
        auto tzValueString = ysonItem.UncheckedAsString();

        auto tzValue = NTzTypes::ParseTzValue<TTzIntegerType<LogicalType>>(tzValueString);
        ValueData_->insertValue(std::get<0>(tzValue));
        TzData_->insertValue(std::get<1>(tzValue));

        cursor->Next();
    }

    void ConsumeUnversionedValues(TUnversionedValueRange values) override
    {
        constexpr auto physicalType = GetPhysicalType(LogicalType);

        for (const auto& value : values) {
            auto insertValue = [&] {
                YT_VERIFY(value.Type == physicalType);

                auto tzValue = NTzTypes::ParseTzValue<TTzIntegerType<LogicalType>>(std::string_view(value.Data.String, value.Length));
                ValueData_->insertValue(std::get<0>(tzValue));
                TzData_->insertValue(std::get<1>(tzValue));
            };

            if constexpr (isNullable) {
                if (value.Type == EValueType::Null) {
                    // TODO(ivanzhukov): precompute how many NULLs in a row do we have and call ConsumeNulls once for that group
                    ConsumeNulls(1);
                } else {
                    NullColumn_->insertValue(0);
                    insertValue();
                }
            } else {
                insertValue();
            }
        }
    }

    void ConsumeYtColumn(const IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> filterHint) override
    {
        if constexpr (isNullable) {
            auto bytemap = BuildNullBytemapForCHColumn(column);
            ReplaceColumnTypeChecked(NullColumn_, std::move(bytemap));
        }

        auto [newValueColumn, newTzColumn] = ConvertTzYTColumnToCHTupleColumn(column, filterHint, LogicalType);
        ReplaceColumnTypeChecked(ValueColumn_, std::move(newValueColumn));
        ReplaceColumnTypeChecked(TzColumn_, std::move(newTzColumn));
    }

    void ConsumeNulls(int count) override
    {
        if (NullColumn_) {
            NullColumn_->getData().resize_fill(NullColumn_->size() + count, 1);
        }
        // If somebody called ConsumeNulls() here, we are probably inside Nullable
        // column, so the exact value here does not matter.
        ValueColumn_->insertManyDefaults(count);
        TzColumn_->insertManyDefaults(count);
    }

    DB::ColumnPtr FlushColumn() override
    {
        DB::Columns underlyingColumns;
        if constexpr (isNullable) {
            // Pass ownership to ColumnNullable and make sure it won't be COWed.
            DB::ColumnVector<DB::UInt8>::Ptr nullColumn = std::move(NullColumn_);
            underlyingColumns.emplace_back(DB::ColumnNullable::create(std::move(ValueColumn_), nullColumn));
            underlyingColumns.emplace_back(DB::ColumnNullable::create(std::move(TzColumn_), nullColumn));
        } else {
            underlyingColumns.emplace_back(std::move(ValueColumn_));
            underlyingColumns.emplace_back(std::move(TzColumn_));
        }
        return DB::ColumnTuple::create(std::move(underlyingColumns));
    }

    DB::DataTypePtr GetDataType() const override
    {
        std::vector<DB::DataTypePtr> dataTypes;
        if constexpr (isNullable) {
            dataTypes.emplace_back(DB::makeNullable(ValueDataType_));
            dataTypes.emplace_back(DB::makeNullable(TzDataType_));
        } else {
            dataTypes.emplace_back(ValueDataType_);
            dataTypes.emplace_back(TzDataType_);
        }
        std::vector<DB::String> names{"value", "tz"};
        return std::make_shared<DB::DataTypeTuple>(dataTypes, names);
    }

private:
    const DB::DataTypePtr ValueDataType_;
    const DB::DataTypePtr TzDataType_;
    DB::IColumn::MutablePtr ValueColumn_;
    DB::IColumn::MutablePtr TzColumn_;
    TColumn* ValueData_ = nullptr;
    DB::ColumnVector<DB::UInt16>* TzData_ = nullptr;
    DB::ColumnVector<DB::UInt8>::MutablePtr NullColumn_;
};

////////////////////////////////////////////////////////////////////////////////

class TStructConverter
    : public TYsonExtractingConverterBase
{
public:
    TStructConverter(std::vector<IConverterPtr> fieldConverters, std::vector<TString> fieldNames)
        : FieldConverters_(std::move(fieldConverters))
        , FieldNames_(std::move(fieldNames))
    {
        for (const auto& [index, fieldName] : Enumerate(FieldNames_)) {
            FieldNameToPosition_[fieldName] = index;
        }
    }

    void InitColumn() override
    {
        for (const auto& fieldConverter : FieldConverters_) {
            fieldConverter->InitColumn();
        }
    }

    void ConsumeYson(TYsonPullParserCursor* cursor) override
    {
        if (cursor->GetCurrent().GetType() == EYsonItemType::BeginList) {
            ConsumePositional(cursor);
        } else if (cursor->GetCurrent().GetType() == EYsonItemType::BeginMap) {
            ConsumeNamed(cursor);
        } else {
            YT_ABORT();
        }
    }

    void ConsumeNulls(int count) override
    {
        // Null is represented as a tuple of defaults.
        for (const auto& fieldConverter : FieldConverters_) {
            fieldConverter->ConsumeNulls(count);
        }
    }

    DB::ColumnPtr FlushColumn() override
    {
        std::vector<DB::IColumn::MutablePtr> underlyingColumns;

        for (const auto& fieldConverter : FieldConverters_) {
            underlyingColumns.emplace_back(fieldConverter->FlushColumn()->assumeMutable());
        }
        return DB::ColumnTuple::create(std::move(underlyingColumns));
    }

    DB::DataTypePtr GetDataType() const override
    {
        std::vector<DB::DataTypePtr> dataTypes;
        for (const auto& FieldConverter : FieldConverters_) {
            dataTypes.emplace_back(FieldConverter->GetDataType());
        }
        return std::make_shared<DB::DataTypeTuple>(dataTypes, std::vector<std::string>(FieldNames_.begin(), FieldNames_.end()));
    }

private:
    std::vector<IConverterPtr> FieldConverters_;
    std::vector<TString> FieldNames_;
    THashMap<TString, int> FieldNameToPosition_;

    void ConsumeNamed(TYsonPullParserCursor* cursor)
    {
        YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::BeginMap);
        cursor->Next();
        std::vector<bool> seenPositions(FieldConverters_.size());
        while (cursor->GetCurrent().GetType() != EYsonItemType::EndMap) {
            auto key = cursor->GetCurrent().UncheckedAsString();
            auto position = GetOrCrash(FieldNameToPosition_, key);
            cursor->Next();
            YT_VERIFY(!seenPositions[position]);
            seenPositions[position] = true;
            FieldConverters_[position]->ConsumeYson(cursor);
        }
        YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::EndMap);
        cursor->Next();

        for (int index = 0; index < std::ssize(seenPositions); ++index) {
            if (!seenPositions[index]) {
                FieldConverters_[index]->ConsumeNulls(1);
            }
        }
    }

    void ConsumePositional(TYsonPullParserCursor* cursor)
    {
        YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::BeginList);
        cursor->Next();
        for (int index = 0; index < std::ssize(FieldConverters_); ++index) {
            if (cursor->GetCurrent().GetType() == EYsonItemType::EndList) {
                FieldConverters_[index]->ConsumeNulls(1);
            } else {
                FieldConverters_[index]->ConsumeYson(cursor);
            }
        }
        YT_VERIFY(cursor->GetCurrent().GetType() == EYsonItemType::EndList);
        cursor->Next();
    }
};

////////////////////////////////////////////////////////////////////////////////

template <class TUnderlyingIntegerType>
class TDecimalConverter
    : public IConverter
{
public:
    static_assert(std::is_same_v<TUnderlyingIntegerType, DB::Int32>
        || std::is_same_v<TUnderlyingIntegerType, DB::Int64>
        || std::is_same_v<TUnderlyingIntegerType, DB::Int128>
        || std::is_same_v<TUnderlyingIntegerType, DB::Int256>);

    using TClickHouseDecimal = DB::Decimal<TUnderlyingIntegerType>;
    using TDecimalColumn = DB::ColumnDecimal<TClickHouseDecimal>;
    static constexpr i64 DecimalSize = sizeof(TUnderlyingIntegerType);

    TDecimalConverter(int precision, int scale)
        : Precision_(precision)
        , DataType_(std::make_shared<DB::DataTypeDecimal<TClickHouseDecimal>>(precision, scale))
    { }

    void InitColumn() override
    {
        Column_ = DataType_->createColumn();
    }

    void ConsumeYson(TYsonPullParserCursor* cursor) override
    {
        auto ysonItem = cursor->GetCurrent();
        auto data = ysonItem.UncheckedAsString();

        YT_ASSERT(data.size() == DecimalSize);

        ParseAndPushBackDecimal(data);

        cursor->Next();
    }

    void ConsumeUnversionedValues(TUnversionedValueRange values) override
    {
        Column_->reserve(values.size());

        for (const auto& value : values) {
            if (value.Type == EValueType::Null) {
                TDecimalConverter::ConsumeNulls(1);
            } else {
                YT_VERIFY(value.Type == EValueType::String);

                TStringBuf ytValue(value.Data.String, value.Length);
                ParseAndPushBackDecimal(ytValue);
            }
        }
    }

    void ConsumeNulls(int count) override
    {
        Column_->insertManyDefaults(count);
    }

    void ConsumeYtColumn(const NTableClient::IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> filterHint) override
    {
        // TODO(dakovalkov): Can be done without materialization to string column.
        auto stringColumn = ConvertStringLikeYTColumnToCHColumn(column, filterHint);

        int rowCount = std::ssize(*stringColumn);
        DecimalColumn()->reserve(rowCount);

        for (int index = 0; index < rowCount; ++index) {
            auto data = stringColumn->getDataAt(index);
            if (data.size == 0) {
                // If actual stored value is Null, underlying YT-column can contain empty string.
                // In this case we can insert arbitrary value into unerlying CH-column.
                Column_->insertDefault();
            } else {
                TStringBuf ytValue(data.data, data.size);
                ParseAndPushBackDecimal(ytValue);
            }
        }
    }

    DB::ColumnPtr FlushColumn() override
    {
        return std::move(Column_);
    }

    DB::DataTypePtr GetDataType() const override
    {
        return DataType_;
    }

private:
    int Precision_;
    DB::DataTypePtr DataType_;
    DB::MutableColumnPtr Column_;

    auto DecimalColumn()
    {
        return dynamic_cast<TDecimalColumn*>(Column_.get());
    }

    void ParseAndPushBackDecimal(TStringBuf ytValue)
    {
        TClickHouseDecimal chValue;

        if constexpr (std::is_same_v<TUnderlyingIntegerType, DB::Int32>) {
            auto parsedValue = TDecimal::ParseBinary32(Precision_, ytValue);
            memcpy(&chValue, &parsedValue, DecimalSize);
        } else if constexpr (std::is_same_v<TUnderlyingIntegerType, DB::Int64>) {
            auto parsedValue = TDecimal::ParseBinary64(Precision_, ytValue);
            memcpy(&chValue, &parsedValue, DecimalSize);
        } else if constexpr (std::is_same_v<TUnderlyingIntegerType, DB::Int128>) {
            auto parsedValue = TDecimal::ParseBinary128(Precision_, ytValue);
            memcpy(&chValue, &parsedValue, DecimalSize);
        } else if constexpr (std::is_same_v<TUnderlyingIntegerType, DB::Int256>) {
            auto parsedValue = TDecimal::ParseBinary256(Precision_, ytValue);
            memcpy(&chValue, &parsedValue, DecimalSize);
        } else {
            YT_ABORT();
        }

        DecimalColumn()->insertValue(chValue);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TNothingConverter
    : public IConverter
{
public:
    void InitColumn() override
    {
        Column_ = DataType_->createColumn();
    }

    void ConsumeYson(TYsonPullParserCursor* /*cursor*/) override
    {
        Column_->insertDefault();
    }

    void ConsumeUnversionedValues(TUnversionedValueRange values) override
    {
        Column_->insertManyDefaults(values.size());
    }

    void ConsumeNulls(int count) override
    {
        Column_->insertManyDefaults(count);
    }

    void ConsumeYtColumn(const NTableClient::IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> /*filterHint*/) override
    {
        Column_->insertManyDefaults(column.ValueCount);
    }

    DB::ColumnPtr FlushColumn() override
    {
        return std::move(Column_);
    }

    DB::DataTypePtr GetDataType() const override
    {
        return DataType_;
    }

private:
    const DB::DataTypePtr DataType_ = std::make_shared<DB::DataTypeNothing>();
    DB::IColumn::MutablePtr Column_;
};


////////////////////////////////////////////////////////////////////////////////

template<ESimpleLogicalValueType LogicalType>
class TLowCardinalityConverter
    : public IConverter
{
public:
    TLowCardinalityConverter(TComplexTypeFieldDescriptor descriptor, DB::DataTypePtr dataType, bool insideOptional)
        : Descriptor_(std::move(descriptor))
        , DataType_(std::move(dataType))
        , InsideOptional_(insideOptional)
    { }

    void InitColumn() override
    {
        Column_ = DataType_->createColumn();
    }

    void ConsumeYson(TYsonPullParserCursor* cursor) override
    {
        auto ysonItem = cursor->GetCurrent();
        if constexpr (
            LogicalType == ESimpleLogicalValueType::Int8 ||
            LogicalType == ESimpleLogicalValueType::Int16 ||
            LogicalType == ESimpleLogicalValueType::Int32 ||
            LogicalType == ESimpleLogicalValueType::Int64 ||
            LogicalType == ESimpleLogicalValueType::Interval ||
            LogicalType == ESimpleLogicalValueType::Interval64 ||
            LogicalType == ESimpleLogicalValueType::Date32)
        {
            LowCardinalityColumn()->insert(ysonItem.UncheckedAsInt64());
        } else if constexpr (
            LogicalType == ESimpleLogicalValueType::Uint8 ||
            LogicalType == ESimpleLogicalValueType::Uint16 ||
            LogicalType == ESimpleLogicalValueType::Uint32 ||
            LogicalType == ESimpleLogicalValueType::Uint64 ||
            LogicalType == ESimpleLogicalValueType::Date ||
            LogicalType == ESimpleLogicalValueType::Datetime)
        {
            LowCardinalityColumn()->insert(ysonItem.UncheckedAsUint64());
        } else if constexpr (LogicalType == ESimpleLogicalValueType::Boolean) {
            LowCardinalityColumn()->insert(ysonItem.UncheckedAsBoolean());
        } else if constexpr (
            LogicalType == ESimpleLogicalValueType::String ||
            LogicalType == ESimpleLogicalValueType::Utf8 ||
            LogicalType == ESimpleLogicalValueType::Json)
        {
            auto str = ysonItem.UncheckedAsString();
            LowCardinalityColumn()->insertData(str.data(), str.size());
        } else {
            YT_ABORT();
        }
        cursor->Next();
    }

    void ConsumeUnversionedValues(TUnversionedValueRange values) override
    {
        for (const auto& value : values) {
            if (value.Type == EValueType::Null) {
                ConsumeNulls(1);
            } else {
                constexpr auto physicalType = GetPhysicalType(LogicalType);
                YT_VERIFY(value.Type == physicalType);

                if constexpr (
                    LogicalType == ESimpleLogicalValueType::Int8 ||
                    LogicalType == ESimpleLogicalValueType::Int16 ||
                    LogicalType == ESimpleLogicalValueType::Int32 ||
                    LogicalType == ESimpleLogicalValueType::Int64 ||
                    LogicalType == ESimpleLogicalValueType::Date32)
                {
                    LowCardinalityColumn()->insert(value.Data.Int64);
                } else if constexpr (
                    LogicalType == ESimpleLogicalValueType::Uint8 ||
                    LogicalType == ESimpleLogicalValueType::Uint16 ||
                    LogicalType == ESimpleLogicalValueType::Uint32 ||
                    LogicalType == ESimpleLogicalValueType::Uint64 ||
                    LogicalType == ESimpleLogicalValueType::Interval ||
                    LogicalType == ESimpleLogicalValueType::Interval64 ||
                    LogicalType == ESimpleLogicalValueType::Date ||
                    LogicalType == ESimpleLogicalValueType::Date32 ||
                    LogicalType == ESimpleLogicalValueType::Datetime)
                {
                    LowCardinalityColumn()->insert(value.Data.Uint64);
                } else if constexpr (
                    LogicalType == ESimpleLogicalValueType::String ||
                    LogicalType == ESimpleLogicalValueType::Utf8 ||
                    LogicalType == ESimpleLogicalValueType::Json)
                {
                    LowCardinalityColumn()->insertData(value.Data.String, value.Length);
                } else {
                    YT_ABORT();
                }
            }
        }
    }

    void ConsumeYtColumn(const IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> filterHint) override
    {
        if constexpr (
            LogicalType == ESimpleLogicalValueType::Int8 ||
            LogicalType == ESimpleLogicalValueType::Int16 ||
            LogicalType == ESimpleLogicalValueType::Int32 ||
            LogicalType == ESimpleLogicalValueType::Int64 ||
            LogicalType == ESimpleLogicalValueType::Interval ||
            LogicalType == ESimpleLogicalValueType::Interval64 ||
            LogicalType == ESimpleLogicalValueType::Uint8 ||
            LogicalType == ESimpleLogicalValueType::Uint16 ||
            LogicalType == ESimpleLogicalValueType::Uint32 ||
            LogicalType == ESimpleLogicalValueType::Uint64 ||
            LogicalType == ESimpleLogicalValueType::Date ||
            LogicalType == ESimpleLogicalValueType::Date32 ||
            LogicalType == ESimpleLogicalValueType::Datetime)
        {
            ReplaceColumnTypeChecked(Column_, ConvertIntegerYTColumnToLowCardinalityCHColumn(column, LogicalType, InsideOptional_));
        } else if constexpr (
            LogicalType == ESimpleLogicalValueType::String ||
            LogicalType == ESimpleLogicalValueType::Utf8 ||
            LogicalType == ESimpleLogicalValueType::Json)
        {
            ReplaceColumnTypeChecked(Column_, ConvertStringLikeYTColumnToLowCardinalityCHColumn(column, filterHint, InsideOptional_));
        } else {
            YT_ABORT();
        }
    }

    void ConsumeNulls(int count) override
    {
        Column_->insertManyDefaults(count);
    }

    auto LowCardinalityColumn()
    {
        return dynamic_cast<DB::ColumnLowCardinality*>(Column_.get());
    }

    DB::ColumnPtr FlushColumn() override
    {
        return std::move(Column_);
    }

    DB::DataTypePtr GetDataType() const override
    {
        return DataType_;
    }

private:
    const TComplexTypeFieldDescriptor Descriptor_;
    const DB::DataTypePtr DataType_;
    DB::IColumn::MutablePtr Column_;
    const bool InsideOptional_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TYTToCHColumnConverter::TImpl
{
public:
    TImpl(TComplexTypeFieldDescriptor descriptor, TConversionSettingsPtr settings, bool isReadConversions)
        : Descriptor_(std::move(descriptor))
        , Settings_(std::move(settings))
        , IsReadConversions_(isReadConversions)
        , RootConverter_(CreateConverter(Descriptor_, /*isOutermost*/ true))
    { }

    void InitColumn()
    {
        RootConverter_->InitColumn();
    }

    void ConsumeUnversionedValues(TUnversionedValueRange values)
    {
        RootConverter_->ConsumeUnversionedValues(values);
    }

    void ConsumeYson(TYsonStringBuf yson)
    {
        TMemoryInput in(yson.AsStringBuf());
        TYsonPullParser parser(&in, EYsonType::Node);
        TYsonPullParserCursor cursor(&parser);
        RootConverter_->ConsumeYson(&cursor);
        YT_VERIFY(cursor->IsEndOfStream());
    }

    void ConsumeNulls(int count)
    {
        // This may result in either adding null or default value in case top-most type is not
        // enclosible in Nullable.
        RootConverter_->ConsumeNulls(count);
    }

    void ConsumeYtColumn(const NTableClient::IUnversionedColumnarRowBatch::TColumn& column, TRange<DB::UInt8> filterHint)
    {
        RootConverter_->ConsumeYtColumn(column, filterHint);
    }

    DB::ColumnPtr FlushColumn()
    {
        return RootConverter_->FlushColumn();
    }

    DB::DataTypePtr GetDataType() const
    {
        return RootConverter_->GetDataType();
    }

private:
    TComplexTypeFieldDescriptor Descriptor_;
    TConversionSettingsPtr Settings_;
    bool IsReadConversions_;
    //! Set while creating converters for a subtree tagged with TzAsTupleTag.
    //! NB: Must be declared before RootConverter_ since it is used during its initialization.
    bool TzAsTuple_ = false;

    IConverterPtr RootConverter_;

    void ValidateReadOnly(const TComplexTypeFieldDescriptor& descriptor)
    {
        if (!IsReadConversions_) {
            THROW_ERROR_EXCEPTION(
                "Field %Qv has type %Qv which is supported only for reading",
                descriptor.GetDescription(),
                *descriptor.GetType());
        }
    }

    TAggregateStateDataTypePtr CreateAggregateStateDataType(
        EAggregateFunction aggregateFunction,
        DB::DataTypePtr argumentType)
    {
        const char* functionName = nullptr;
        switch (aggregateFunction) {
            case EAggregateFunction::Min:
                functionName = "min";
                break;
            case EAggregateFunction::Max:
                functionName = "max";
                break;
            case EAggregateFunction::Sum:
                functionName = "sum";
                break;
            case EAggregateFunction::Avg:
                functionName = "avg";
                break;
        }
        YT_VERIFY(functionName);

        DB::DataTypes argumentTypes{std::move(argumentType)};
        DB::AggregateFunctionProperties properties;
        auto function = DB::AggregateFunctionFactory::instance().get(
            functionName,
            DB::NullsAction::EMPTY,
            argumentTypes,
            /*parameters*/ {},
            properties);
        return std::make_shared<DB::DataTypeAggregateFunction>(function, argumentTypes, /*parameters*/ DB::Array{});
    }

    template <class TCreateConverter>
    IConverterPtr CreateTzLogicalTypeConverter(ESimpleLogicalValueType valueType, TCreateConverter&& createConverter)
    {
        switch (valueType) {
            #define CASE_TZ(caseValueType, TColumn, dataType) \
                case ESimpleLogicalValueType::caseValueType: \
                    return createConverter.template operator()<ESimpleLogicalValueType::caseValueType, TColumn>(dataType);

            #define CASE_TZ_NUMERIC(caseValueType, CHType) CASE_TZ( \
                caseValueType, \
                DB::ColumnVector<TTzIntegerType<ESimpleLogicalValueType::caseValueType>>, \
                std::make_shared<DB::DataType##CHType>())
            #define CASE_TZ_DECIMAL(caseValueType, scale) CASE_TZ( \
                caseValueType, \
                DB::ColumnDecimal<DB::DateTime64>, \
                std::make_shared<DB::DataTypeDateTime64>(scale))

            CASE_TZ_NUMERIC(TzDate, Date)
            CASE_TZ_NUMERIC(TzDatetime, DateTime)
            CASE_TZ_DECIMAL(TzTimestamp, 6)
            CASE_TZ_NUMERIC(TzDate32, Date32)
            CASE_TZ_DECIMAL(TzDatetime64, 0)
            CASE_TZ_DECIMAL(TzTimestamp64, 6)

            #undef CASE_TZ
            #undef CASE_TZ_NUMERIC
            #undef CASE_TZ_DECIMAL

            default:
                YT_ABORT();
        }
    }

    IConverterPtr CreateTzTupleConverter(ESimpleLogicalValueType valueType, bool isNullable)
    {
        return CreateTzLogicalTypeConverter(
            valueType,
            [isNullable] <ESimpleLogicalValueType LogicalType, class TColumn> (DB::DataTypePtr dataType) -> IConverterPtr {
                if (isNullable) {
                    return std::make_unique<TTzColumnToTupleConverter<LogicalType, TColumn, true>>(std::move(dataType));
                }
                return std::make_unique<TTzColumnToTupleConverter<LogicalType, TColumn, false>>(std::move(dataType));
            });
    }

    template <class TCreateConverter>
    IConverterPtr CreateSimpleLogicalTypeConverter(
        ESimpleLogicalValueType valueType,
        const TComplexTypeFieldDescriptor& descriptor,
        TCreateConverter createConverter)
    {
        switch (valueType) {
            #define CASE(caseValueType, TColumn, dataType) \
                case ESimpleLogicalValueType::caseValueType: \
                    return createConverter.template operator()<ESimpleLogicalValueType::caseValueType, TColumn>(dataType);

            #define CASE_SIMPLE_NUMERIC(caseValueType, TCppType) CASE(caseValueType, DB::ColumnVector<TCppType>, std::make_shared<DB::DataTypeNumber<TCppType>>())
            #define CASE_NUMERIC(caseValueType, TCppType, dataType) CASE(caseValueType, DB::ColumnVector<TCppType>, dataType)

            CASE_SIMPLE_NUMERIC(Uint8, DB::UInt8)
            CASE_SIMPLE_NUMERIC(Uint16, ui16)
            CASE_SIMPLE_NUMERIC(Uint32, ui32)
            CASE_SIMPLE_NUMERIC(Uint64, ui64)
            CASE_SIMPLE_NUMERIC(Int8, DB::Int8)
            CASE_SIMPLE_NUMERIC(Int16, i16)
            CASE_SIMPLE_NUMERIC(Int32, i32)
            CASE_SIMPLE_NUMERIC(Int64, i64)
            CASE_SIMPLE_NUMERIC(Float, float)
            CASE_SIMPLE_NUMERIC(Double, double)
            // YT Interval logical type stores microseconds between two timestamps
            CASE_NUMERIC(Interval, i64, std::make_shared<DB::DataTypeInterval>(DB::IntervalKind::Kind::Microsecond))
            CASE_NUMERIC(Interval64, i64, std::make_shared<DB::DataTypeInterval>(DB::IntervalKind::Kind::Microsecond))
            CASE_NUMERIC(Boolean, DB::UInt8, GetDataTypeBoolean())
            // TODO(max42): specify timezone explicitly here.
            CASE_NUMERIC(Date, ui16, std::make_shared<DB::DataTypeDate>())
            CASE_NUMERIC(Date32, i32, std::make_shared<DB::DataTypeDate32>())
            CASE_NUMERIC(Datetime, ui32, std::make_shared<DB::DataTypeDateTime>())
            // YT DateTime64 logical type stores timestamp in seconds so scale of underlying Decimal is equal to 0
            CASE(Datetime64, DB::ColumnDecimal<DB::DateTime64>, std::make_shared<DB::DataTypeDateTime64>(0))
            // YT Timestamp64 logical type stores timestamp in microseconds so scale of underlying Decimal is equal to 6
            CASE(Timestamp64, DB::ColumnDecimal<DB::DateTime64>, std::make_shared<DB::DataTypeDateTime64>(6))
            CASE(String, DB::ColumnString, std::make_shared<DB::DataTypeString>())
            CASE(Utf8, DB::ColumnString,  std::make_shared<DB::DataTypeString>())
            CASE(Timestamp, DB::ColumnDecimal<DB::DateTime64>, std::make_shared<DB::DataTypeDateTime64>(6))

            #undef CASE
            #undef CASE_SIMPLE_NUMERIC
            #undef CASE_NUMERIC

            case ESimpleLogicalValueType::Null:
            case ESimpleLogicalValueType::Void:
                return createConverter.template operator()<ESimpleLogicalValueType::Void, DB::ColumnNothing>(
                    std::make_shared<DB::DataTypeNullable>(std::make_shared<DB::DataTypeNothing>()));

            case ESimpleLogicalValueType::Json:
                ValidateReadOnly(descriptor);
                return createConverter.template operator()<ESimpleLogicalValueType::Json, DB::ColumnString>(
                    std::make_shared<DB::DataTypeString>());

            default:
                if (IsTzType(valueType)) {
                    if (TzAsTuple_) {
                        return CreateTzTupleConverter(valueType, /*isNullable*/ false);
                    }
                    return CreateTzLogicalTypeConverter(valueType, createConverter);
                }
                ThrowConversionError(descriptor, "Converting YT simple logical value type %v to ClickHouse is not supported", valueType);
        }
    }

    IConverterPtr CreateLowCardinalityConverter(const TComplexTypeFieldDescriptor& descriptor, bool insideOptional = false)
    {
        IConverterPtr converter;
        if (descriptor.GetType()->GetMetatype() == ELogicalMetatype::Optional) {
            if (insideOptional) {
                return nullptr;
            }
            return CreateLowCardinalityConverter(descriptor.OptionalElement(), true);
        } else if (descriptor.GetType()->GetMetatype() == ELogicalMetatype::Simple) {
            auto valueType = descriptor.GetType()->AsSimpleTypeRef().GetElement();
            switch (valueType) {
                #define CASE(caseValueType, TColumn, innerDataType)                                                                  \
                    case ESimpleLogicalValueType::caseValueType: {                                                                                            \
                        auto dataType = insideOptional ?                                                                             \
                            std::make_shared<DB::DataTypeLowCardinality>(std::make_shared<DB::DataTypeNullable>(innerDataType)) :    \
                            std::make_shared<DB::DataTypeLowCardinality>(innerDataType);                                             \
                        converter = std::make_unique<TLowCardinalityConverter<ESimpleLogicalValueType::caseValueType>>(                                       \
                            descriptor,                                                                                              \
                            dataType,                                                                                                \
                            insideOptional);                                                                                         \
                    }                                                                                                                \
                    break;

                #define CASE_SIMPLE_NUMERIC(caseValueType, TCppType) CASE(caseValueType, DB::ColumnVector<TCppType>, std::make_shared<DB::DataTypeNumber<TCppType>>())
                #define CASE_NUMERIC(caseValueType, TCppType, innerDataType) CASE(caseValueType, DB::ColumnVector<TCppType>, innerDataType)

                CASE_SIMPLE_NUMERIC(Uint8, DB::UInt8)
                CASE_SIMPLE_NUMERIC(Uint16, ui16)
                CASE_SIMPLE_NUMERIC(Uint32, ui32)
                CASE_SIMPLE_NUMERIC(Uint64, ui64)
                CASE_SIMPLE_NUMERIC(Int8, DB::Int8)
                CASE_SIMPLE_NUMERIC(Int16, i16)
                CASE_SIMPLE_NUMERIC(Int32, i32)
                CASE_SIMPLE_NUMERIC(Int64, i64)
                CASE_NUMERIC(Interval, i64, std::make_shared<DB::DataTypeInterval>(DB::IntervalKind::Kind::Microsecond))
                CASE_NUMERIC(Interval64, i64, std::make_shared<DB::DataTypeInterval>(DB::IntervalKind::Kind::Microsecond))
                CASE_NUMERIC(Date, ui16, std::make_shared<DB::DataTypeDate>())
                CASE_NUMERIC(Date32, i32, std::make_shared<DB::DataTypeDate32>())
                CASE_NUMERIC(Datetime, ui32, std::make_shared<DB::DataTypeDateTime>())
                CASE(String, DB::ColumnString, std::make_shared<DB::DataTypeString>())
                CASE(Utf8, DB::ColumnString,  std::make_shared<DB::DataTypeString>())

                #undef CASE
                #undef CASE_SIMPLE_NUMERIC
                #undef CASE_NUMERIC

                case ESimpleLogicalValueType::Json: {
                    ValidateReadOnly(descriptor);
                    auto dataType = insideOptional
                        ? std::make_shared<DB::DataTypeLowCardinality>(std::make_shared<DB::DataTypeNullable>(std::make_shared<DB::DataTypeString>()))
                        : std::make_shared<DB::DataTypeLowCardinality>(std::make_shared<DB::DataTypeString>());
                    converter = std::make_unique<TLowCardinalityConverter<ESimpleLogicalValueType::Json>>(descriptor, dataType, insideOptional);
                    break;
                }

                default:
                    converter = nullptr;
            }
        }
        return converter;
    }

    IConverterPtr CreateOptionalConverter(const TComplexTypeFieldDescriptor& descriptor, bool isOutermost)
    {
        auto [innerDescriptor, nestingLevel] = NComplexTypes::UnwrapOptionalAndTagged(descriptor);
        const auto& innerType = innerDescriptor.GetType();

        if (innerType->GetMetatype() == ELogicalMetatype::Simple &&
            IsTzType(innerType->AsSimpleTypeRef().GetElement()) &&
            TzAsTuple_)
        {
            auto converter = CreateTzTupleConverter(innerType->AsSimpleTypeRef().GetElement(), /*isNullable*/ true);
            if (nestingLevel > 1) {
                return std::make_unique<TOptionalConverter<false, true>>(std::move(converter), nestingLevel);
            }
            return converter;
        }

        IConverterPtr underlyingConverter;
        if (innerType->GetMetatype() == ELogicalMetatype::Simple &&
            (innerType->AsSimpleTypeRef().GetElement() == ESimpleLogicalValueType::Null ||
             innerType->AsSimpleTypeRef().GetElement() == ESimpleLogicalValueType::Void))
        {
            // Null and Void are represented as optional<nothing>.
            ++nestingLevel;
            underlyingConverter = CreateNothingConverter();
        } else {
            underlyingConverter = CreateConverter(innerDescriptor);
        }

        bool canBeInsideNullable = underlyingConverter->GetDataType()->canBeInsideNullable();
        if (innerType->GetMetatype() == ELogicalMetatype::AggregateState &&
            innerType->IsNullable() &&
            !canBeInsideNullable)
        {
            ++nestingLevel;
        }

        YT_VERIFY(nestingLevel > 0);

        if (!canBeInsideNullable || nestingLevel >= 2) {
            ValidateReadOnly(descriptor);
        }

        bool isV1Optional = isOutermost && nestingLevel == 1 && !IsV3Composite(descriptor.GetType());
        if (isV1Optional) {
            if (Settings_->Composite->EnableComplexNullConverison) {
                return std::make_unique<TOptionalConverter<true, true>>(std::move(underlyingConverter), nestingLevel);
            } else {
                return std::make_unique<TOptionalConverter<true, false>>(std::move(underlyingConverter), nestingLevel);
            }
        } else {
            if (Settings_->Composite->EnableComplexNullConverison) {
                return std::make_unique<TOptionalConverter<false, true>>(std::move(underlyingConverter), nestingLevel);
            } else {
                return std::make_unique<TOptionalConverter<false, false>>(std::move(underlyingConverter), nestingLevel);
            }
        }
    }

    IConverterPtr CreateListConverter(const TComplexTypeFieldDescriptor& descriptor)
    {
        auto underlyingConverter = CreateConverter(descriptor.ListElement());

        return std::make_unique<TListConverter>(std::move(underlyingConverter));
    }

    IConverterPtr CreateDictConverter(const TComplexTypeFieldDescriptor& descriptor)
    {
        auto keyConverter = CreateConverter(descriptor.DictKey());
        auto valueConverter = CreateConverter(descriptor.DictValue());

        // Not all types that can be used as a dict key in YT can also be used as keys in a CH Map.
        // In case the key type does not satisfy CH constraints we perform read-only conversion.
        if (!DB::DataTypeMap::isValidKeyType(keyConverter->GetDataType())) {
            ValidateReadOnly(descriptor);
        }

        return std::make_unique<TDictConverter>(std::move(keyConverter), std::move(valueConverter));
    }

    IConverterPtr CreateTupleConverter(const TComplexTypeFieldDescriptor& descriptor)
    {
        auto tupleLength = std::ssize(descriptor.GetType()->AsTupleTypeRef().GetElements());
        std::vector<IConverterPtr> itemConverters;
        for (int index = 0; index < tupleLength; ++index) {
            itemConverters.emplace_back(CreateConverter(descriptor.TupleElement(index)));
        }

        return std::make_unique<TTupleConverter>(std::move(itemConverters));
    }

    IConverterPtr CreateStructConverter(const TComplexTypeFieldDescriptor& descriptor)
    {
        auto structLength = std::ssize(descriptor.GetType()->AsStructTypeRef().GetFields());
        std::vector<IConverterPtr> fieldConverters;
        std::vector<TString> fieldNames;
        for (const auto& structField : descriptor.GetType()->AsStructTypeRef().GetFields()) {
            fieldNames.emplace_back(structField.Name);
        }
        for (int index = 0; index < structLength; ++index) {
            fieldConverters.emplace_back(CreateConverter(descriptor.StructField(index)));
        }

        return std::make_unique<TStructConverter>(std::move(fieldConverters), std::move(fieldNames));
    }

    IConverterPtr CreateDecimalConverter(const TComplexTypeFieldDescriptor& descriptor)
    {
        const auto& decimalType = descriptor.GetType()->AsDecimalTypeRef();
        int precision = decimalType.GetPrecision();
        int scale = decimalType.GetScale();

        if (precision <= static_cast<int>(DB::DecimalUtils::max_precision<DB::Decimal32>)) {
            return std::make_unique<TDecimalConverter<DB::Int32>>(precision, scale);
        } else if (precision <= static_cast<int>(DB::DecimalUtils::max_precision<DB::Decimal64>)) {
            return std::make_unique<TDecimalConverter<DB::Int64>>(precision, scale);
        } else if (precision <= static_cast<int>(DB::DecimalUtils::max_precision<DB::Decimal128>)) {
            return std::make_unique<TDecimalConverter<DB::Int128>>(precision, scale);
        } else if (precision <= static_cast<int>(DB::DecimalUtils::max_precision<DB::Decimal256>)) {
            return std::make_unique<TDecimalConverter<DB::Int256>>(precision, scale);
        }

        YT_ABORT();
    }

    IConverterPtr CreateNothingConverter()
    {
        return std::make_unique<TNothingConverter>();
    }

    template <class TArgument>
    IConverterPtr CreateAccumulatorStateConverter(
        EAggregateFunction aggregateFunction,
        TAggregateStateDataTypePtr dataType)
    {
        using TAccumulator = DB::NearestFieldType<TArgument>;
        if (aggregateFunction == EAggregateFunction::Sum) {
            using TSum = DB::AggregateFunctionSum<
                TArgument,
                TAccumulator,
                DB::AggregateFunctionSumData<TAccumulator>,
                DB::AggregateFunctionTypeSum
            >;
            YT_VERIFY(dynamic_cast<const TSum*>(dataType->getFunction().get()));

            constexpr auto LogicalType = std::is_floating_point_v<TAccumulator>
                ? ESimpleLogicalValueType::Double
                : (std::is_signed_v<TAccumulator> ? ESimpleLogicalValueType::Int64 : ESimpleLogicalValueType::Uint64);
            using TDestination = TSumStateDestination<TAccumulator>;
            return std::make_unique<TSimpleValueConverter<LogicalType, TDestination>>(TDestination(std::move(dataType)));
        }

        YT_VERIFY(aggregateFunction == EAggregateFunction::Avg);
        YT_VERIFY(dynamic_cast<const DB::AggregateFunctionAvg<TArgument>*>(dataType->getFunction().get()));
        return std::make_unique<TAvgStateConverter<TAccumulator>>(std::move(dataType));
    }

    IConverterPtr CreateAggregateStateConverter(const TComplexTypeFieldDescriptor& descriptor)
    {
        const auto& aggregate = descriptor.GetType()->AsAggregateStateTypeRef();
        auto aggregateFunction = aggregate.GetFunction();
        auto argumentType = aggregate.GetArgumentType()->AsSimpleTypeRef().GetElement();
        bool usesAccumulator = aggregateFunction == EAggregateFunction::Sum || aggregateFunction == EAggregateFunction::Avg;
        if (argumentType == ESimpleLogicalValueType::Uuid) {
            ValidateReadOnly(descriptor);
            return std::make_unique<TRawYsonToStringConverter>(descriptor, Settings_);
        }
        return CreateSimpleLogicalTypeConverter(
            argumentType,
            descriptor,
            [&] <ESimpleLogicalValueType LogicalType, class TColumn> (DB::DataTypePtr dataType) -> IConverterPtr {
                auto stateType = CreateAggregateStateDataType(aggregateFunction, std::move(dataType));
                if constexpr (requires { typename TColumn::ValueType; }) {
                    using TArgument = typename TColumn::ValueType;
                    if constexpr (std::is_arithmetic_v<TArgument>) {
                        if (usesAccumulator) {
                            return CreateAccumulatorStateConverter<TArgument>(aggregateFunction, std::move(stateType));
                        }
                    }
                }

                YT_VERIFY(!usesAccumulator);
                using TDestination = TAggregateStateDestination<TColumn>;
                return std::make_unique<TSimpleValueConverter<LogicalType, TDestination>>(TDestination(std::move(stateType)));
            });
    }

    IConverterPtr CreateConverter(const TComplexTypeFieldDescriptor& descriptor, bool isOutermost = false)
    {
        const auto& type = descriptor.GetType();
        if (type->GetMetatype() == ELogicalMetatype::Simple) {
            const auto& simpleType = type->AsSimpleTypeRef();
            if (simpleType.GetElement() == ESimpleLogicalValueType::Any) {
                return std::make_unique<TRawYsonToStringConverter>(descriptor, Settings_);
            } else if (
                simpleType.GetElement() == ESimpleLogicalValueType::Null ||
                simpleType.GetElement() == ESimpleLogicalValueType::Void)
            {
                // Despite the fact we do not have a data type similar to CH's nothing,
                // the easiest way to treat null and void as optional<nothing>.
                return CreateOptionalConverter(descriptor, isOutermost);
            } else {
                return CreateSimpleLogicalTypeConverter(
                    simpleType.GetElement(),
                    descriptor,
                    [] <ESimpleLogicalValueType LogicalType, class TColumn> (DB::DataTypePtr dataType) {
                        using TDestination = TScalarColumnDestination<TColumn>;
                        return std::make_unique<TSimpleValueConverter<LogicalType, TDestination>>(
                            TDestination(std::move(dataType)));
                    });
            }
        } else if (type->GetMetatype() == ELogicalMetatype::Optional) {
            return CreateOptionalConverter(descriptor, isOutermost);
        } else if (type->GetMetatype() == ELogicalMetatype::List) {
            return CreateListConverter(descriptor);
        } else if (type->GetMetatype() == ELogicalMetatype::Dict) {
            return CreateDictConverter(descriptor);
        } else if (type->GetMetatype() == ELogicalMetatype::Tuple) {
            return CreateTupleConverter(descriptor);
        } else if (type->GetMetatype() == ELogicalMetatype::Struct) {
            return CreateStructConverter(descriptor);
        } else if (type->GetMetatype() == ELogicalMetatype::Decimal) {
            return CreateDecimalConverter(descriptor);
        } else if (type->GetMetatype() == ELogicalMetatype::AggregateState) {
            return CreateAggregateStateConverter(descriptor);
        } else if (type->GetMetatype() == ELogicalMetatype::Tagged) {
            if (type->AsTaggedTypeRef().GetTag() == TzAsTupleTag) {
                auto oldTzAsTuple = std::exchange(TzAsTuple_, true);
                auto converter = CreateConverter(descriptor.TaggedElement(), isOutermost);
                TzAsTuple_ = oldTzAsTuple;
                return converter;
            }
            if (type->AsTaggedTypeRef().GetTag() == LowCardinalityTag) {
                if (auto converter = CreateLowCardinalityConverter(descriptor.Detag())) {
                    return converter;
                }
            }
            return CreateConverter(descriptor.TaggedElement(), isOutermost);
        } else {
            ValidateReadOnly(descriptor);
            // Perform fallback to raw yson.
            return std::make_unique<TRawYsonToStringConverter>(descriptor, Settings_);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

TYTToCHColumnConverter::TYTToCHColumnConverter(
    TComplexTypeFieldDescriptor descriptor,
    TConversionSettingsPtr settings,
    bool isReadConversions)
    : Impl_(std::make_unique<TImpl>(std::move(descriptor), std::move(settings), isReadConversions))
{ }

void TYTToCHColumnConverter::InitColumn()
{
    Impl_->InitColumn();
}

void TYTToCHColumnConverter::ConsumeUnversionedValues(TUnversionedValueRange values)
{
    return Impl_->ConsumeUnversionedValues(values);
}

void TYTToCHColumnConverter::ConsumeYson(TYsonStringBuf yson)
{
    return Impl_->ConsumeYson(yson);
}

DB::ColumnPtr TYTToCHColumnConverter::FlushColumn()
{
    return Impl_->FlushColumn();
}

DB::DataTypePtr TYTToCHColumnConverter::GetDataType() const
{
    return Impl_->GetDataType();
}

void TYTToCHColumnConverter::ConsumeNulls(int count)
{
    return Impl_->ConsumeNulls(count);
}

void TYTToCHColumnConverter::ConsumeYtColumn(
    const NTableClient::IUnversionedColumnarRowBatch::TColumn& column,
    TRange<DB::UInt8> filterHint)
{
    return Impl_->ConsumeYtColumn(column, filterHint);
}

TYTToCHColumnConverter::~TYTToCHColumnConverter() = default;

TYTToCHColumnConverter::TYTToCHColumnConverter(
    TYTToCHColumnConverter&& other)
    : Impl_(std::move(other.Impl_))
{ }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
