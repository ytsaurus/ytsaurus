#pragma once

#include "public.h"

#include <yt/yt/library/query/engine_api/public.h>

#include <optional>
#include <string>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TSpecValidationContext
{
    //! Cluster for YT paths with neither `cluster` nor `clusters` in the writer-conflict check.
    const std::optional<std::string> PipelineCluster;
    const NQueryClient::IColumnEvaluatorCachePtr ColumnEvaluatorCache;

    TSpecValidationContext();
    explicit TSpecValidationContext(std::optional<std::string> pipelineCluster);
};

////////////////////////////////////////////////////////////////////////////////

struct TNoopSpecValidator
{
    static void Validate(const auto& /*spec*/, const TSpecValidationContext& /*context*/)
    { }
};

////////////////////////////////////////////////////////////////////////////////

#define YT_FLOW_EXTEND_SPEC_VALIDATION(validateFunction)         \
    using TValidatorBase = TValidator;                           \
    struct TValidator                                            \
    {                                                            \
        static void Validate(                                    \
            const auto& spec,                                    \
            const ::NYT::NFlow::TSpecValidationContext& context) \
        {                                                        \
            TValidatorBase::Validate(spec, context);             \
            validateFunction(spec, context);                     \
        }                                                        \
    }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
