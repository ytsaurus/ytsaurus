#include "expression_evaluator.h"

#include "function_registry.h"

#include <yt/yt/orm/library/query/helpers.h>
#include <yt/yt/orm/library/query/query_rewriter.h>

#include <yt/yt/orm/library/attributes/attribute_path.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/concurrency/context_switch.h>

#include <yt/yt/core/ypath/tokenizer.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/library/query/base/query_preparer.h>

#include <yt/yt/library/query/engine/folding_profiler.h>

#include <yt/yt/library/query/engine_api/query_evaluator.h>

#include <library/cpp/yt/misc/variant.h>

#include <library/cpp/threading/thread_local/thread_local.h>

#include <util/string/cast.h>

namespace NYT::NOrm::NQuery {
namespace {

using namespace NQueryClient::NAst;
using namespace NTableClient;
using namespace NYPath;

////////////////////////////////////////////////////////////////////////////////

using NYson::TYsonStringBuf;

////////////////////////////////////////////////////////////////////////////////

const NLogging::TLogger Logger("ExpressionEvaluator");

////////////////////////////////////////////////////////////////////////////////

void ValidateAttributeType(EValueType valueType)
{
    switch (valueType) {
        case EValueType::Int64:
        case EValueType::Uint64:
        case EValueType::Double:
        case EValueType::Boolean:
        case EValueType::String:
        case EValueType::Any:
            return;
        case EValueType::Min:
        case EValueType::TheBottom:
        case EValueType::Null:
        case EValueType::Composite:
        case EValueType::Max:
            THROW_ERROR_EXCEPTION("Attribute type %Qlv is not supported", valueType);
    }
}

void ValidateAttributePaths(const std::vector<TTypedAttributePath>& typedAttributePaths)
{
    if (typedAttributePaths.empty()) {
        THROW_ERROR_EXCEPTION("At least one attribute path must be provided");
    }

    for (const auto& typedPath : typedAttributePaths) {
        NAttributes::ValidateAttributePath(typedPath.Path);
    }

    for (size_t i = 0; i < typedAttributePaths.size(); ++i) {
        for (size_t j = 0; j < typedAttributePaths.size(); ++j) {
            if (i == j) {
                continue;
            }
            if (typedAttributePaths[i].Path == typedAttributePaths[j].Path) {
                THROW_ERROR_EXCEPTION(
                    "Attribute paths must be unique, but %Qv is found more than once",
                    typedAttributePaths[i].Path);
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

TUnversionedValue MakeUnversionedValue(
    EValueType valueType,
    const TNonOwningAttributePayload& payload,
    TObjectsHolder* /*objectsHolder*/)
{
    if (const auto* stringPayloadPtr = std::get_if<TStringBuf>(&payload)) {
        THROW_ERROR_EXCEPTION_UNLESS(valueType == EValueType::String,
            "Values of type %Qlv cannot be parsed from TStringBuf payload",
            valueType);
        return MakeUnversionedStringValue(*stringPayloadPtr);
    }

    const auto& ysonPayload = std::get<TYsonStringBuf>(payload);
    auto ysonPayloadBuf = ysonPayload.AsStringBuf();
    if (!ysonPayloadBuf) {
        THROW_ERROR_EXCEPTION_UNLESS(valueType == EValueType::Any,
            "Values of type %Qlv cannot be parsed from empty payload",
            valueType);
        return MakeUnversionedAnyValue(ysonPayloadBuf);
    }

    TMemoryInput input(ysonPayloadBuf);
    NYson::TYsonPullParser parser(&input, NYson::EYsonType::Node);

    if (parser.IsEntity()) {
        return MakeUnversionedNullValue();
    }

    switch (valueType) {
        case EValueType::String: {
            return MakeUnversionedStringValue(parser.ParseString());
        }
        case EValueType::Int64: {
            return MakeUnversionedInt64Value(parser.ParseInt64());
        }
        case EValueType::Uint64: {
            return MakeUnversionedUint64Value(parser.ParseUint64());
        }
        case EValueType::Double: {
            return MakeUnversionedDoubleValue(parser.ParseDouble());
        }
        case EValueType::Boolean: {
            return MakeUnversionedBooleanValue(parser.ParseBoolean());
        }
        case EValueType::Any: {
            return MakeUnversionedAnyValue(ysonPayloadBuf);
        }
        default:
            // Attribute type validation should have been performed earlier.
            YT_ABORT();
    }
}

////////////////////////////////////////////////////////////////////////////////

class TExpressionEvaluatorBase
    : public IExpressionEvaluator
{
public:
    TErrorOr<NQueryClient::TValue> Evaluate(
        const std::vector<TNonOwningAttributePayload>& attributePayloads,
        const TRowBufferPtr& rowBuffer) const override
    {
        try {
            const auto& columns = Schema_->Columns();
            if (attributePayloads.size() != columns.size()) {
                THROW_ERROR_EXCEPTION("Invalid number of attributes: expected %v, but got %v",
                    columns.size(),
                    attributePayloads.size());
            }

            TObjectsHolder temporaryObjectsHolder;
            std::vector<TUnversionedValue> inputValues;
            inputValues.reserve(attributePayloads.size());
            for (int index = 0; index < std::ssize(columns); ++index) {
                inputValues.push_back(MakeUnversionedValue(
                    columns[index].GetWireType(),
                    attributePayloads[index],
                    &temporaryObjectsHolder));
            }

            return EvaluateExpression(TRange(inputValues.data(), inputValues.size()), rowBuffer);
        } catch (const std::exception& ex) {
            return TError("Error evaluating query")
                .With("query", Source_)
                .With(ex);
        }
    }

    TErrorOr<NQueryClient::TValue> Evaluate(
        const TNonOwningAttributePayload& attributePayload,
        const TRowBufferPtr& rowBuffer) const override
    {
        return Evaluate(std::vector<TNonOwningAttributePayload>{attributePayload}, rowBuffer);
    }

    TFuture<void> GenerateCode(const IInvokerPtr& /*invoker*/) const override
    {
        // The code is generated at creation.
        return OKFuture;
    }

protected:
    const TTableSchemaPtr Schema_;

    TExpressionEvaluatorBase(
        std::string source,
        std::vector<TColumnSchema> columns)
        : Schema_(New<TTableSchema>(std::move(columns)))
        , Source_(std::move(source))
    { }

private:
    const std::string Source_;

    virtual NQueryClient::TValue EvaluateExpression(
        TRange<NQueryClient::TValue> inputValues,
        const TRowBufferPtr& rowBuffer) const = 0;
};

////////////////////////////////////////////////////////////////////////////////

NQueryClient::TConstFunctionProfilerMapPtr GetFunctionProfilers(const TExpressionFunctionRegistry* functions)
{
    return functions && functions->GetTypeInferrers()
        ? functions->GetFunctionProfilers()
        : NQueryClient::GetBuiltinFunctionProfilers();
}

NQueryClient::TConstExpressionPtr PrepareOrmExpression(
    const NQueryClient::TParsedSource& parsedQuery,
    const TTableSchema& schema,
    const TExpressionFunctionRegistry* functions)
{
    try {
        auto typeInferrers = functions ? functions->GetTypeInferrers() : nullptr;
        return typeInferrers
            ? NQueryClient::PrepareExpression(parsedQuery, schema, typeInferrers)
            : NQueryClient::PrepareExpression(parsedQuery, schema);
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Failed to create query evaluation context")
            .With("source", parsedQuery.Source)
            .With(ex);
    }
}

//! Fills the literals and opaque data of #context and returns its native code generator.
NQueryClient::TCGExpressionGenerator ProfileExpression(
    NQueryClient::TQueryEvaluationContext* context,
    const TTableSchemaPtr& schema,
    const NQueryClient::TConstFunctionProfilerMapPtr& functionProfilers)
{
    return NQueryClient::Profile(
        context->Expression,
        schema,
        /*id*/ nullptr,
        &context->Variables,
        /*useCanonicalNullRelations*/ false,
        NCodegen::EExecutionBackend::Native,
        functionProfilers);
}

void InstantiateExpression(
    NQueryClient::TQueryEvaluationContext* context,
    const NQueryClient::TCGExpressionImage& image)
{
    context->Instance = image.Instantiate();
    // YTORM-553 Initialize variables.
    context->Variables.GetLiteralValues();
}

NQueryClient::TQueryEvaluationContextPtr CreateEvaluationContext(
    const NQueryClient::TParsedSource& parsedQuery,
    const TTableSchemaPtr& schema,
    const TExpressionFunctionRegistry* functions)
{
    auto expression = PrepareOrmExpression(parsedQuery, *schema, functions);

    try {
        return NQueryClient::CreateQueryEvaluationContext(
            std::move(expression),
            schema,
            GetFunctionProfilers(functions));
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Failed to create query evaluation context")
            .With("source", parsedQuery.Source)
            .With(ex);
    }
}

////////////////////////////////////////////////////////////////////////////////

class TExpressionEvaluator
    : public TExpressionEvaluatorBase
{
public:
    TExpressionEvaluator(
        const NQueryClient::TParsedSource& parsedQuery,
        std::vector<TColumnSchema> columns,
        const TExpressionFunctionRegistry* functions = nullptr)
        : TExpressionEvaluatorBase(parsedQuery.Source, std::move(columns))
        , EvaluationContext_(CreateEvaluationContext(parsedQuery, Schema_, functions))
    { }

    EValueType GetResultType() const override
    {
        return EvaluationContext_->Expression->GetWireType();
    }

    bool UsesFunctionContext() const override
    {
        return EvaluationContext_->Variables.HasFunctionContext();
    }

private:
    const NQueryClient::TQueryEvaluationContextPtr EvaluationContext_;

    NQueryClient::TValue EvaluateExpression(
        TRange<NQueryClient::TValue> inputValues,
        const TRowBufferPtr& rowBuffer) const override
    {
        return EvaluateQuery(*EvaluationContext_, inputValues, rowBuffer);
    }
};

////////////////////////////////////////////////////////////////////////////////

//! Native code of an expression; shared by the evaluation contexts of all threads.
struct TCompiledExpression final
{
    NQueryClient::TCGExpressionImage Image;
    //! Set when a single context serves all threads.
    NQueryClient::TQueryEvaluationContextPtr SharedContext;
};

using TCompiledExpressionPtr = TIntrusivePtr<TCompiledExpression>;

////////////////////////////////////////////////////////////////////////////////

//! Generates the code once, on whichever thread runs it first.
class TExpressionCodegen final
{
public:
    explicit TExpressionCodegen(TCallback<TCompiledExpressionPtr()> generate)
        : Generate_(std::move(generate))
    { }

    //! Returns at once if another thread has started generating.
    void Run()
    {
        if (Started_.exchange(true)) {
            return;
        }
        try {
            Promise_.TrySet(Generate_());
        } catch (const std::exception& ex) {
            Promise_.TrySet(TError(ex));
        }
        Generate_.Reset();
    }

    TFuture<TCompiledExpressionPtr> GetFuture() const
    {
        return Promise_.ToFuture();
    }

private:
    const TPromise<TCompiledExpressionPtr> Promise_ = NewPromise<TCompiledExpressionPtr>();

    TCallback<TCompiledExpressionPtr()> Generate_;
    std::atomic<bool> Started_ = false;
};

using TExpressionCodegenPtr = TIntrusivePtr<TExpressionCodegen>;

////////////////////////////////////////////////////////////////////////////////

class TThreadSafeExpressionEvaluator
    : public TExpressionEvaluatorBase
{
public:
    TThreadSafeExpressionEvaluator(
        const NQueryClient::TParsedSource& parsedQuery,
        std::vector<TColumnSchema> columns,
        const TExpressionFunctionRegistry* functions)
        : TExpressionEvaluatorBase(parsedQuery.Source, std::move(columns))
        , Expression_(PrepareOrmExpression(parsedQuery, *Schema_, functions))
        , FunctionProfilers_(GetFunctionProfilers(functions))
        , Profiled_(PrepareCodegen(parsedQuery.Source))
        , Compiled_(Profiled_.Codegen->GetFuture())
    { }

    EValueType GetResultType() const override
    {
        return Expression_->GetWireType();
    }

    bool UsesFunctionContext() const override
    {
        return Profiled_.HasFunctionContext;
    }

    TFuture<void> GenerateCode(const IInvokerPtr& invoker) const override
    {
        if (Compiled_.IsSet()) {
            return Compiled_.AsVoid();
        }

        auto future = Compiled_.AsVoid().ToImmediatelyCancelable(/*propagateCancelation*/ false);
        if (invoker) {
            invoker->Invoke(MakeGuardedCallback(
                BIND(&TExpressionCodegen::Run, Profiled_.Codegen),
                BIND([future] {
                    future.Cancel(TError("Expression code generation was canceled"));
                })));
        } else {
            Profiled_.Codegen->Run();
        }
        return future;
    }

private:
    struct TProfiledExpression
    {
        bool HasFunctionContext = false;
        TExpressionCodegenPtr Codegen;
    };

    const NQueryClient::TConstExpressionPtr Expression_;
    const NQueryClient::TConstFunctionProfilerMapPtr FunctionProfilers_;
    const TProfiledExpression Profiled_;
    const TFuture<TCompiledExpressionPtr> Compiled_;

    ::NThreading::TThreadLocalValue<
        NQueryClient::TQueryEvaluationContextPtr,
        ::NThreading::EThreadLocalImpl::StdThreadLocal
    > PerThreadContexts_;

    TProfiledExpression PrepareCodegen(std::string source) const
    {
        auto wrapError = [source = std::move(source)] (const std::exception& ex) {
            return TError("Failed to create query evaluation context")
                .With("source", source)
                .With(ex);
        };

        auto context = New<NQueryClient::TQueryEvaluationContext>();
        context->Expression = Expression_;
        NQueryClient::TCGExpressionGenerator generator;
        try {
            generator = ProfileExpression(context.Get(), Schema_, FunctionProfilers_);
        } catch (const std::exception& ex) {
            THROW_ERROR(wrapError(ex));
        }
        bool hasFunctionContext = context->Variables.HasFunctionContext();

        // TODO(grigminakov): Empty opaque data alone does not guarantee thread safety.
        // Replace this temporary heuristic in YTORM-1835.
        if (!context->Variables.GetOpaqueData().Empty()) {
            // Each thread profiles its own context and shares the code.
            context.Reset();
        }

        auto codegen = New<TExpressionCodegen>(BIND([
            generator = std::move(generator),
            context = std::move(context),
            wrapError
        ] {
            try {
                auto compiled = New<TCompiledExpression>();
                compiled->Image = generator();
                if (context) {
                    InstantiateExpression(context.Get(), compiled->Image);
                    compiled->SharedContext = context;
                }
                return compiled;
            } catch (const std::exception& ex) {
                THROW_ERROR(wrapError(ex));
            }
        }));

        return {
            .HasFunctionContext = hasFunctionContext,
            .Codegen = std::move(codegen),
        };
    }

    NQueryClient::TValue EvaluateExpression(
        TRange<NQueryClient::TValue> inputValues,
        const TRowBufferPtr& rowBuffer) const override
    {
        if (!Compiled_.IsSet()) {
            // NB: Never waits for a task queued behind evaluations: either generates the code here
            // or waits for the thread that is generating it.
            Profiled_.Codegen->Run();
        }
        const auto& compiled = Compiled_.BlockingGet()
            .ValueOrThrow();
        if (compiled->SharedContext) {
            return EvaluateQuery(*compiled->SharedContext, inputValues, rowBuffer);
        }

        NConcurrency::TForbidContextSwitchGuard guard;
        auto result = EvaluateQuery(GetThreadLocalEvaluationContext(*compiled), inputValues, rowBuffer);
        // Literal data may belong to a context that is destroyed when this thread exits.
        if (IsStringLikeType(result.Type)) {
            THROW_ERROR_EXCEPTION_UNLESS(rowBuffer, "A row buffer is required for string-like query results");
            rowBuffer->CaptureValue(&result);
        }

        return result;
    }

    const NQueryClient::TQueryEvaluationContext& GetThreadLocalEvaluationContext(
        const TCompiledExpression& compiled) const
    {
        auto& context = PerThreadContexts_.GetRef();
        if (!context) {
            auto newContext = New<NQueryClient::TQueryEvaluationContext>();
            newContext->Expression = Expression_;
            // Profiling the same expression reproduces the variable layout the shared code expects.
            ProfileExpression(newContext.Get(), Schema_, FunctionProfilers_);
            InstantiateExpression(newContext.Get(), compiled.Image);
            context = std::move(newContext);
        }

        return *context;
    }
};

////////////////////////////////////////////////////////////////////////////////

std::string GetFakeTableColumnName(TYPathBuf attributePath)
{
    static const std::string Default = "data";
    return attributePath.empty()
        ? Default
        : std::string(attributePath);
}

TReferenceExpressionPtr CreateFakeTableColumnReference(
    TYPathBuf attributePath,
    TObjectsHolder* holder)
{
    return holder->New<TReferenceExpression>(
        NQueryClient::NullSourceLocation,
        GetFakeTableColumnName(attributePath));
}

TTypedAttributePath GetMatchingAttributePath(
    TYPathBuf queryAttributePath,
    const std::vector<TTypedAttributePath>& typedAttributePaths)
{
    std::optional<TTypedAttributePath> result = std::nullopt;
    for (const auto& dataAttributePath : typedAttributePaths) {
        if (NYPath::HasPrefix(queryAttributePath, dataAttributePath.Path)) {
            if (!result || dataAttributePath.Path.size() > result->Path.size()) {
                result = dataAttributePath;
            }
        }
    }
    THROW_ERROR_EXCEPTION_UNLESS(result, "Attribute path %Qv refers to a forbidden attribute",
        queryAttributePath);
    return *result;
}

TExpressionPtr CreateFakeTableAttributeSelector(
    TYPathBuf queryAttributePath,
    const std::vector<TTypedAttributePath>& typedAttributePaths,
    TObjectsHolder* holder)
{
    try {
        auto typedDataAttributePath = GetMatchingAttributePath(queryAttributePath, typedAttributePaths);
        const auto& dataAttributePath = typedDataAttributePath.Path;
        auto queryAttributePathSuffix = queryAttributePath.substr(dataAttributePath.size());

        if (queryAttributePathSuffix.empty()) {
            return CreateFakeTableColumnReference(dataAttributePath, holder);
        }

        auto subtype = typedDataAttributePath.TypeResolver->ResolveType(queryAttributePathSuffix);
        ValidateAttributeType(subtype);
        return holder->New<TFunctionExpression>(
            NQueryClient::NullSourceLocation,
            GetYsonExtractFunction(subtype),
            TExpressionList{
                CreateFakeTableColumnReference(dataAttributePath, holder),
                holder->New<TLiteralExpression>(
                    NQueryClient::NullSourceLocation,
                    std::string(queryAttributePathSuffix))});
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Error creating query selector for attribute path %Qv",
            queryAttributePath)
            .With(ex);
    }
}

std::vector<TColumnSchema> CreateColumnsFromPaths(const std::vector<TTypedAttributePath>& typedAttributePaths)
{
    std::vector<TColumnSchema> columns;
    for (const auto& typedPath : typedAttributePaths) {
        auto type = typedPath.TypeResolver->ResolveType();
        ValidateAttributeType(type);
        columns.emplace_back(GetFakeTableColumnName(typedPath.Path), type);
    }
    return columns;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

IExpressionEvaluatorPtr CreateExpressionEvaluator(
    TStringBuf query,
    std::vector<TColumnSchema> columns)
{
    auto parsedQuery = ParseSource(query, NQueryClient::EParseMode::Expression);
    auto queryExpression = std::get<TExpressionPtr>(parsedQuery->AstHead.Ast);
    auto& objectsHolder = parsedQuery->AstHead;

    std::optional<std::string> tableName;
    auto referenceMapping = [&] (const TReference& reference) {
        if (reference.TableName) {
            if (tableName) {
                if (tableName != reference.TableName) {
                    THROW_ERROR_EXCEPTION(
                        "Query %Qv contains conflicting table names: expected %Qv, but got %Qv",
                        query,
                        tableName,
                        reference.TableName);
                }
            } else {
                tableName = reference.TableName;
            }
        }
        return objectsHolder.New<TReferenceExpression>(
            NQueryClient::NullSourceLocation,
            reference.ColumnName);
    };
    TQueryRewriter rewriter(&objectsHolder, std::move(referenceMapping));
    objectsHolder.Ast = rewriter.Run(queryExpression);

    return New<TExpressionEvaluator>(*parsedQuery, std::move(columns));
}

IExpressionEvaluatorPtr CreateOrmExpressionEvaluator(
    std::unique_ptr<NQueryClient::TParsedSource> parsedQuery,
    std::vector<TTypedAttributePath> typedAttributePaths,
    EExpressionEvaluatorMode mode,
    const TExpressionFunctionRegistry* functions)
{
    ValidateAttributePaths(typedAttributePaths);

    auto columns = CreateColumnsFromPaths(typedAttributePaths);

    auto queryExpression = std::get<TExpressionPtr>(parsedQuery->AstHead.Ast);
    auto& astHead = parsedQuery->AstHead;

    auto referenceMapping = [&] (const TReference& reference) {
        if (reference.TableName) {
            THROW_ERROR_EXCEPTION("Table references are not supported");
        }
        return CreateFakeTableAttributeSelector(TYPath(reference.ColumnName), typedAttributePaths, &astHead);
    };
    TQueryRewriter rewriter(&astHead, std::move(referenceMapping));
    astHead.Ast = rewriter.Run(queryExpression);

    if (mode == EExpressionEvaluatorMode::ThreadSafe) {
        return New<TThreadSafeExpressionEvaluator>(*parsedQuery, std::move(columns), functions);
    }
    return New<TExpressionEvaluator>(*parsedQuery, std::move(columns), functions);
}

IExpressionEvaluatorPtr CreateOrmExpressionEvaluator(
    std::unique_ptr<NQueryClient::TParsedSource> parsedQuery,
    std::vector<TYPath> attributePaths,
    EExpressionEvaluatorMode mode,
    const TExpressionFunctionRegistry* functions)
{
    std::vector<TTypedAttributePath> typedAttributePaths;
    typedAttributePaths.reserve(attributePaths.size());

    for (auto& path : attributePaths) {
        typedAttributePaths.push_back(TTypedAttributePath{
            .Path = std::move(path),
            .TypeResolver = GetTypeResolver(NTableClient::EValueType::Any),
        });
    }

    return CreateOrmExpressionEvaluator(
        std::move(parsedQuery),
        std::move(typedAttributePaths),
        mode,
        functions);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NOrm::NQuery
