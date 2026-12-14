#pragma once

#include "public.h"

#include <yt/yt/library/query/base/ast.h>

#include <util/generic/hash.h>
#include <util/generic/noncopyable.h>

#include <functional>

namespace NYT::NOrm::NQuery {

////////////////////////////////////////////////////////////////////////////////

class TExpressionFunctionRegistry
    : public TNonCopyable
{
public:
    //! Register deterministic, reentrant scalar functions before freezing the registry.
    void Register(
        std::string name,
        NQueryClient::ITypeInferrerPtr typeInferrer,
        NQueryClient::IFunctionCodegenPtr functionProfiler);

    void Freeze();

    //! Both maps stay unset until the first function is registered.
    NQueryClient::TConstTypeInferrerMapPtr GetTypeInferrers() const;
    NQueryClient::TConstFunctionProfilerMapPtr GetFunctionProfilers() const;

    NQueryClient::NAst::TExpressionPtr FoldLiteralCalls(
        TObjectsHolder* holder,
        NQueryClient::NAst::TExpressionPtr expression) const;

private:
    using TConstantEvaluator = std::function<
        std::optional<NQueryClient::NAst::TLiteralValue>(const NQueryClient::NAst::TLiteralValueList&)>;

    class TConstantFolder;

    NQueryClient::TTypeInferrerMapPtr TypeInferrers_;
    NQueryClient::TFunctionProfilerMapPtr FunctionProfilers_;
    THashMap<std::string, TConstantEvaluator> ConstantEvaluators_;
    bool Frozen_ = false;

    static TConstantEvaluator TryCreateConstantEvaluator(
        const std::string& name,
        const NQueryClient::ITypeInferrerPtr& typeInferrer,
        const NQueryClient::IFunctionCodegenPtr& functionProfiler);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NOrm::NQuery
