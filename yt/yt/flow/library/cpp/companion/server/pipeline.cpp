#include "pipeline.h"

#include <yt/yt/core/ytree/convert.h>

#include <util/system/getpid.h>

namespace NYT::NFlow::NCompanionServer {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

void TPipeline::Add(TComputationId computationId, ECompanionComputationType type)
{
    auto [it, inserted] = Computations_.emplace(std::move(computationId), type);
    THROW_ERROR_EXCEPTION_UNLESS(inserted,
        "Computation %Qv is already registered in the companion pipeline",
        it->first);
}

const THashMap<TComputationId, ECompanionComputationType>& TPipeline::GetComputations() const
{
    return Computations_;
}

bool TPipeline::HasComputation(const TComputationId& computationId) const
{
    return Computations_.contains(computationId);
}

void TPipeline::AddOrderedSource(std::string connectorClass, TOrderedSourceFactory factory)
{
    THROW_ERROR_EXCEPTION_IF(connectorClass.empty(), "Ordered source class must not be empty");
    THROW_ERROR_EXCEPTION_UNLESS(factory, "Ordered source factory must not be empty");

    auto [it, inserted] = OrderedSourceFactories_.emplace(std::move(connectorClass), std::move(factory));

    if (!inserted) {
        THROW_ERROR_EXCEPTION("Ordered source class %Qv is already registered in the companion pipeline",
            it->first);
    }
}

const TOrderedSourceFactory* TPipeline::FindOrderedSourceFactory(const std::string& connectorClass) const
{
    auto it = OrderedSourceFactories_.find(connectorClass);
    return it == OrderedSourceFactories_.end() ? nullptr : &it->second;
}

const THashSet<std::string>& TPipeline::GetResourceClassNames() const
{
    return ResourceClassNames_;
}

NCompanion::TCompanionInfoPtr TPipeline::BuildCompanionInfo() const
{
    auto info = New<NCompanion::TCompanionInfo>();
    info->ProcessId = GetPID();
    info->SupportsThrottlerCallbacks = true;
    for (const auto& [computationId, type] : Computations_) {
        auto computationInfo = New<NCompanion::TCompanionComputationInfo>();
        computationInfo->ComputationId = computationId;
        computationInfo->CompanionComputationType = type;
        EmplaceOrCrash(info->Computations, computationId, std::move(computationInfo));
    }
    return info;
}

NYson::TYsonString TPipeline::BuildCompanionInfoPayload() const
{
    return NYson::ConvertToYsonString(BuildCompanionInfo());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
