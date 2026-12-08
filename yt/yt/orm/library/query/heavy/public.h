#pragma once

#include <yt/yt/orm/library/query/public.h>

#include <yt/yt/core/misc/public.h>

#include <yt/yt/library/query/engine_api/public.h>

#include <library/cpp/yt/misc/enum.h>

#include <library/cpp/yt/yson_string/public.h>

namespace NYT::NOrm::NQuery {

////////////////////////////////////////////////////////////////////////////////

struct TTypedAttributePath
{
    NYPath::TYPath Path;
    const ITypeResolver* TypeResolver;
};

using TNonOwningAttributePayload = std::variant<TStringBuf, NYson::TYsonStringBuf>;

class TExpressionFunctionRegistry;

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EExpressionEvaluatorMode,
    (SingleThread)
    (ThreadSafe)
);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(IExpressionEvaluator)
DECLARE_REFCOUNTED_STRUCT(IFilterMatcher)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NOrm::NQuery
