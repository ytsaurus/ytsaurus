#pragma once

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/services/workload_manager/common/service_id.h>

namespace NKikimr::NWorkloadManager {

NActors::IActor* CreateResourcePoolRegistry();

}   // namespace NKikimr::NWorkloadManager
