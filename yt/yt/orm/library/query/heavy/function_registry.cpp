#include "function_registry.h"

#include <yt/yt/orm/library/query/misc.h>

#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/library/query/base/ast_visitors.h>
#include <yt/yt/library/query/base/expr_builder_base.h>
#include <yt/yt/library/query/base/functions.h>
#include <yt/yt/library/query/base/helpers.h>
#include <yt/yt/library/query/base/query_common.h>

#include <yt/yt/library/query/engine_api/builtin_function_profiler.h>
#include <yt/yt/library/query/engine_api/query_evaluator.h>

#include <library/cpp/yt/assert/assert.h>

namespace NYT::NOrm::NQuery {

using namespace NQueryClient::NAst;

////////////////////////////////////////////////////////////////////////////////

namespace {

bool IsScalarLiteralType(NTableClient::EValueType type)
{
    return NTableClient::IsValueType(type) && type != NTableClient::EValueType::Any;
}

TLiteralValue ConvertValueToLiteral(NQueryClient::TValue value)
{
    using NTableClient::EValueType;

    switch (value.Type) {
        case EValueType::Null:
            return TNullLiteralValue{};

        case EValueType::Int64:
            return value.Data.Int64;

        case EValueType::Uint64:
            return value.Data.Uint64;

        case EValueType::Double:
            return value.Data.Double;

        case EValueType::Boolean:
            return value.Data.Boolean;

        case EValueType::String:
            return value.AsString();

        default:
            THROW_ERROR_EXCEPTION("Unsupported literal result type %Qv", value.Type);
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TExpressionFunctionRegistry::TConstantFolder
    : public TRewriter<TConstantFolder>
{
public:
    TConstantFolder(
        TObjectsHolder* holder,
        const THashMap<std::string, TConstantEvaluator>& evaluators)
        : TRewriter(holder)
        , Evaluators_(evaluators)
    { }

    TExpressionPtr OnFunction(TFunctionExpressionPtr functionExpr)
    {
        auto* call = static_cast<TFunctionExpression*>(TRewriter::OnFunction(functionExpr));
        auto evaluatorIt = Evaluators_.find(NQueryClient::ToLower(call->FunctionName));
        if (evaluatorIt == Evaluators_.end()) {
            return call;
        }

        std::vector<TLiteralValue> arguments;
        arguments.reserve(call->Arguments.size());
        for (auto* argument : call->Arguments) {
            auto literal = TryExtractSingleLiteralValue({argument});
            if (!literal) {
                return call;
            }
            arguments.push_back(std::move(*literal));
        }

        if (auto result = evaluatorIt->second(arguments)) {
            return Head->New<TLiteralExpression>(functionExpr->SourceLocation, std::move(*result));
        }
        return call;
    }

private:
    const THashMap<std::string, TConstantEvaluator>& Evaluators_;
};

////////////////////////////////////////////////////////////////////////////////

void TExpressionFunctionRegistry::Register(
    std::string name,
    NQueryClient::ITypeInferrerPtr typeInferrer,
    NQueryClient::IFunctionCodegenPtr functionProfiler)
{
    YT_VERIFY(!Frozen_);

    THROW_ERROR_EXCEPTION_IF(name.empty(), "Expression function name cannot be empty");
    THROW_ERROR_EXCEPTION_UNLESS(typeInferrer && functionProfiler && !typeInferrer->IsAggregate(),
        "Expression function %Qv requires a scalar type inferrer and a native function profiler",
        name);

    name = NQueryClient::ToLower(name);

    auto builtinTypeInferrers = NQueryClient::GetBuiltinTypeInferrers();
    auto builtinProfilers = NQueryClient::GetBuiltinFunctionProfilers();
    THROW_ERROR_EXCEPTION_IF(
        builtinTypeInferrers->contains(name) ||
        builtinProfilers->contains(name) ||
        (TypeInferrers_ && TypeInferrers_->contains(name)),
        "Expression function %Qv is already registered",
        name);

    auto evaluator = TryCreateConstantEvaluator(name, typeInferrer, functionProfiler);

    if (!TypeInferrers_) {
        TypeInferrers_ = New<NQueryClient::TTypeInferrerMap>();
        FunctionProfilers_ = New<NQueryClient::TFunctionProfilerMap>();
        MergeFrom(TypeInferrers_.Get(), *builtinTypeInferrers);
        MergeFrom(FunctionProfilers_.Get(), *builtinProfilers);
    }

    TypeInferrers_->emplace(name, std::move(typeInferrer));
    FunctionProfilers_->emplace(name, std::move(functionProfiler));
    if (evaluator) {
        ConstantEvaluators_.emplace(std::move(name), std::move(evaluator));
    }
}

void TExpressionFunctionRegistry::Freeze()
{
    Frozen_ = true;
}

NQueryClient::TConstTypeInferrerMapPtr TExpressionFunctionRegistry::GetTypeInferrers() const
{
    return TypeInferrers_;
}

NQueryClient::TConstFunctionProfilerMapPtr TExpressionFunctionRegistry::GetFunctionProfilers() const
{
    return FunctionProfilers_;
}

TExpressionPtr TExpressionFunctionRegistry::FoldLiteralCalls(TObjectsHolder* holder, TExpressionPtr expression) const
{
    if (!expression || ConstantEvaluators_.empty()) {
        return expression;
    }
    return TConstantFolder(holder, ConstantEvaluators_).Visit(expression);
}

TExpressionFunctionRegistry::TConstantEvaluator TExpressionFunctionRegistry::TryCreateConstantEvaluator(
    const std::string& name,
    const NQueryClient::ITypeInferrerPtr& typeInferrer,
    const NQueryClient::IFunctionCodegenPtr& functionProfiler)
{
    using NTableClient::EValueType;

    auto constraints = typeInferrer->GetNormalizedConstraints(name);
    auto resultTypes = constraints.TypeConstraints[constraints.ReturnType];
    if (constraints.RepeatedType ||
        resultTypes.GetSize() != 1 ||
        !IsScalarLiteralType(resultTypes.GetFront()))
    {
        return {};
    }

    std::vector<EValueType> argumentTypes;
    std::vector<NTableClient::TColumnSchema> columns;
    std::vector<NQueryClient::TConstExpressionPtr> arguments;
    for (int argument : constraints.FormalArguments) {
        auto types = constraints.TypeConstraints[argument];
        if (types.GetSize() != 1 || !IsScalarLiteralType(types.GetFront())) {
            return {};
        }
        auto type = types.GetFront();
        argumentTypes.push_back(type);
        auto columnName = Format("arg_%v", columns.size());
        columns.emplace_back(columnName, type);
        arguments.push_back(New<NQueryClient::TReferenceExpression>(columns.back().LogicalType(), columnName));
    }

    auto functionProfilers = New<NQueryClient::TFunctionProfilerMap>();
    functionProfilers->emplace(name, functionProfiler);

    auto expression = New<NQueryClient::TFunctionExpression>(resultTypes.GetFront(), name, std::move(arguments));
    auto context = NQueryClient::CreateQueryEvaluationContext(
        std::move(expression),
        New<NTableClient::TTableSchema>(std::move(columns)),
        functionProfilers);
    if (!context->Variables.GetOpaqueData().Empty()) {
        return {};
    }

    return [context = std::move(context), argumentTypes = std::move(argumentTypes), name] (
        const TLiteralValueList& literals) -> std::optional<TLiteralValue>
    {
        if (literals.size() != argumentTypes.size()) {
            return std::nullopt;
        }

        std::vector<NQueryClient::TValue> values;
        values.reserve(literals.size());
        for (int index = 0; index < std::ssize(literals); ++index) {
            const auto& literal = literals[index];
            auto expectedType = argumentTypes[index];
            THROW_ERROR_EXCEPTION_UNLESS(NQueryClient::GetTypes(literal).Get(expectedType),
                "No matching function %Qv",
                name)
                .With("argument_index", index + 1)
                .With("expected_type", expectedType)
                .With("actual_type", NQueryClient::GetType(literal));
            auto value = NQueryClient::GetValue(literal);
            if (value.Type != expectedType && value.Type != EValueType::Null) {
                value = NQueryClient::CastValueWithCheck(value, expectedType);
            }
            values.push_back(value);
        }

        auto rowBuffer = New<NTableClient::TRowBuffer>();
        return ConvertValueToLiteral(NQueryClient::EvaluateQuery(*context, values, rowBuffer));
    };
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NOrm::NQuery
