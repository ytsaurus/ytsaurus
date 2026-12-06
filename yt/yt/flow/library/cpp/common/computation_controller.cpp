#include "computation_controller.h"

#include "spec.h"

namespace NYT::NFlow {

using namespace NApi;

////////////////////////////////////////////////////////////////////////////////

IClientPtr TComputationControllerContextBase::GetClient() const
{
    THROW_ERROR_EXCEPTION_UNLESS(PipelinePath.GetCluster().has_value(), "Pipeline path must have cluster");
    return ClientsCache->GetClient(*PipelinePath.GetCluster());
}

IResourcePtr TComputationControllerContextBase::GetStaticResource(const char resourceId[])
{
    return GetStaticResource(TResourceId(resourceId));
}

IResourcePtr TComputationControllerContextBase::GetStaticResource(const TResourceId& resourceId)
{
    auto resource = GetOrDefault(StaticResources, resourceId);
    if (!resource) {
        THROW_ERROR_EXCEPTION("Static resource is not found")
            .With("resource_id", resourceId);
    }
    return resource;
}

void IComputationController::TParametersBase::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void IComputationController::TDynamicParametersBase::Register(TRegistrar registrar)
{
    registrar.Parameter("weight_multiplier", &TThis::WeightMultiplier)
        .Default(1.0)
        .GreaterThan(0);

    registrar.Parameter("interrupting_weight_multiplier", &TThis::InterruptingWeightMultiplier)
        .Default(0.1)
        .GreaterThan(0);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
