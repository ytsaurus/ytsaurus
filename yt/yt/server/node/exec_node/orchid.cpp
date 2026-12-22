#include "gpu_manager.h"
#include "job_controller.h"
#include "orchid.h"
#include "scheduler_connector.h"
#include "slot_manager.h"

#include <yt/yt/library/profiling/solomon/exporter.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/virtual.h>

namespace NYT::NExecNode {

using namespace NJobAgent;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

NYTree::IYPathServicePtr GetOrchidService(const IBootstrap* bootstrap)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto mapService = CreateCompositeMapService();

    mapService->AddChild(
        "job_resource_manager",
        bootstrap->GetJobResourceManager()->GetOrchidService());
    mapService->AddChild(
        "job_controller",
        bootstrap->GetJobController()->GetOrchidService());
    mapService->AddChild(
        "gpu_manager",
        bootstrap->GetGpuManager()->GetOrchidService());
    mapService->AddChild(
        "slot_manager",
        bootstrap->GetSlotManager()->GetOrchidService());
    mapService->AddChild(
        "scheduler_connector",
        bootstrap->GetSchedulerConnector()->GetOrchidService());
    mapService->AddChild(
        "job_proxy_sensors",
        bootstrap->GetJobProxySolomonExporter()->GetSensorService());

    return mapService;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
