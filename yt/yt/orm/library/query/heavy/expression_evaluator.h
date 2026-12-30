#pragma once

#include "public.h"

#include <yt/yt/client/table_client/public.h>

#include <yt/yt/core/actions/public.h>

#include <yt/yt/core/yson/public.h>

#include <yt/yt/library/query/base/public.h>
#include <yt/yt/library/query/base/query_preparer.h>

namespace NYT::NOrm::NQuery {

////////////////////////////////////////////////////////////////////////////////

struct IExpressionEvaluator
    : public TRefCounted
{
    virtual NTableClient::EValueType GetResultType() const = 0;

    virtual TErrorOr<NQueryClient::TValue> Evaluate(
        const std::vector<TNonOwningAttributePayload>& attributePayloads,
        const NTableClient::TRowBufferPtr& rowBuffer Y_LIFETIME_BOUND) const = 0;

    //! Shortcut for the input vector of size 1.
    virtual TErrorOr<NQueryClient::TValue> Evaluate(
        const TNonOwningAttributePayload& attributePayload,
        const NTableClient::TRowBufferPtr& rowBuffer Y_LIFETIME_BOUND) const = 0;

    //! A function context can retain state between evaluations.
    virtual bool UsesFunctionContext() const = 0;

    //! Thread-safe evaluators compile via #invoker or on first use. A null invoker starts compilation inline.
    //! The future reports compilation errors. Single-threaded evaluators compile at construction.
    //! Canceling the returned future or dropping the task only cancels this caller's wait.
    virtual TFuture<void> GenerateCode(const IInvokerPtr& invoker) const = 0;
};

DEFINE_REFCOUNTED_TYPE(IExpressionEvaluator)

////////////////////////////////////////////////////////////////////////////////

IExpressionEvaluatorPtr CreateExpressionEvaluator(
    TStringBuf query,
    std::vector<NQueryClient::TColumnSchema> columns);

IExpressionEvaluatorPtr CreateOrmExpressionEvaluator(
    std::unique_ptr<NQueryClient::TParsedSource> parsedQuery,
    std::vector<TTypedAttributePath> typedAttributePaths,
    EExpressionEvaluatorMode mode = EExpressionEvaluatorMode::SingleThread,
    const TExpressionFunctionRegistry* functions = nullptr);

//! Shortcut for paths of type Any.
IExpressionEvaluatorPtr CreateOrmExpressionEvaluator(
    std::unique_ptr<NQueryClient::TParsedSource> parsedQuery,
    std::vector<NYPath::TYPath> attributePaths = {""},
    EExpressionEvaluatorMode mode = EExpressionEvaluatorMode::SingleThread,
    const TExpressionFunctionRegistry* functions = nullptr);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NOrm::NQuery
