#pragma once

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/services/workload_manager/gateway_internal.h>

namespace NKikimr::NWorkloadManager {

NActors::TActorId MakeWorkloadManagerStateActorId(ui32 nodeId);

NActors::IActor* CreateWorkloadManagerStateActor(std::shared_ptr<NPrivate::TWorkloadManagerGateway> gateway);

}   // namespace NKikimr::NWorkloadManager
