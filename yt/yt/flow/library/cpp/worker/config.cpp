#include "config.h"

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/bus/tcp/config.h>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

void TWorkerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("bus", &TThis::Bus)
        .DefaultNew();
    registrar.Parameter("message_service_threads", &TThis::MessageServiceThreads)
        .Default(3);
    registrar.Parameter("file_storage", &TThis::FileStorage)
        .Default();
    registrar.Parameter("state_cache", &TThis::StateCache)
        .DefaultNew();
    registrar.Parameter("initial_controller_connector", &TThis::InitialControllerConnector)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
