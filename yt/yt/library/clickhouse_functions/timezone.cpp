#include <yt/yt/library/tz_types/tz_types.h>

#include <Columns/IColumn.h>

#include <Common/Exception.h>

#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>

#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>

#include <type_traits>

namespace DB::ErrorCodes {

extern const int ILLEGAL_TYPE_OF_ARGUMENT;

} // namespace DB::ErrorCodes

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

template <bool ToIndex>
class TFunctionTimezone
    : public DB::IFunction
{
public:
    static constexpr auto name = ToIndex ? "YTTzIndex" : "YTTzName";

    static DB::FunctionPtr create(DB::ContextPtr /*context*/)
    {
        return std::make_shared<TFunctionTimezone>();
    }

    std::string getName() const override
    {
        return name;
    }

    size_t getNumberOfArguments() const override
    {
        return 1;
    }

    bool useDefaultImplementationForConstants() const override
    {
        return true;
    }

    bool useDefaultImplementationForNulls() const override
    {
        // The nested value of a NULL may be an invalid timezone.
        return false;
    }

    bool canBeExecutedOnDefaultArguments() const override
    {
        // A shared LowCardinality dictionary may contain unused, invalid names or IDs.
        return false;
    }

    bool isSuitableForShortCircuitArgumentsExecution(const DB::DataTypesWithConstInfo& /*arguments*/) const override
    {
        return true;
    }

    DB::DataTypePtr getReturnTypeImpl(const DB::DataTypes& arguments) const override
    {
        const auto& argument = arguments[0];
        using TArgumentType = std::conditional_t<ToIndex, DB::DataTypeString, DB::DataTypeUInt16>;
        if (!argument->onlyNull() && !DB::removeNullable(argument)->equals(TArgumentType())) {
            throw DB::Exception(
                DB::ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument of function {}, expected {}",
                argument->getName(),
                name,
                TArgumentType().getName());
        }

        using TResultType = std::conditional_t<ToIndex, DB::DataTypeUInt16, DB::DataTypeString>;
        auto resultType = std::make_shared<TResultType>();
        return argument->isNullable() ? DB::makeNullable(resultType) : resultType;
    }

    DB::ColumnPtr executeImpl(
        const DB::ColumnsWithTypeAndName& arguments,
        const DB::DataTypePtr& resultType,
        size_t inputRowCount) const override
    {
        const auto& input = *arguments[0].column;
        auto result = resultType->createColumn();
        result->reserve(inputRowCount);
        for (ssize_t index = 0, count = std::ssize(input); index < count; ++index) {
            if (input.isNullAt(index)) {
                result->insertDefault();
            } else if constexpr (ToIndex) {
                auto id = NTzTypes::GetTzIndex(input.getDataAt(index).toView());
                result->insert(static_cast<ui16>(id));
            } else {
                auto timezone = NTzTypes::GetTzName(input.getUInt(index));
                result->insertData(timezone.data(), timezone.size());
            }
        }
        return result;
    }
};

////////////////////////////////////////////////////////////////////////////////

REGISTER_FUNCTION(CHYT_Timezone)
{
    factory.registerFunction<TFunctionTimezone</*ToIndex*/ true>>();
    factory.registerFunction<TFunctionTimezone</*ToIndex*/ false>>();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
