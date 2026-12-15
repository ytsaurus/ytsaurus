#include "coordination_helper.h"

#include "global_worker_manager.h"

namespace NYql {

TString ICoordinationHelper::GetGrpcHost() const
{
    const auto ip = GetIp();
    if (ip.empty()) {
        return GetHostname();
    }
    return ip.Contains(':') ? "[" + ip + "]" : ip;
}

void ICoordinationHelper::StartGlobalWorker(
    NActors::TActorSystem* actorSystem,
    const TVector<TResourceManagerOptions>& resourceUploaderOptions,
    IMetricsRegistryPtr metricsRegistry)
{
    StartGlobalWorker(
        actorSystem,
        resourceUploaderOptions,
        std::move(metricsRegistry),
        {.TargetCapacity = ComputeTargetCapacity(resourceUploaderOptions)});
}

} // namespace NYql
