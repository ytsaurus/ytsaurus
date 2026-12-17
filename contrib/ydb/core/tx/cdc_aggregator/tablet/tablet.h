#pragma once

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/library/actors/core/actor.h>

namespace NKikimr::NCdcAggregator {

IActor* CreateCdcAggregator(const NActors::TActorId& tablet, TTabletStorageInfo* info);

} // namespace NKikimr::NCdcAggregator
