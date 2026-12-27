#include "spec_validation.h"

#include "column_evaluator_cache.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

TSpecValidationContext::TSpecValidationContext()
    : TSpecValidationContext(std::nullopt)
{ }

TSpecValidationContext::TSpecValidationContext(std::optional<std::string> pipelineCluster)
    : PipelineCluster(std::move(pipelineCluster))
    , ColumnEvaluatorCache(CreateFastColumnEvaluatorCache())
{ }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
