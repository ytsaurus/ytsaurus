#pragma once

#include <contrib/ydb/core/persqueue/writer/writer.h>
#include <contrib/ydb/library/actors/core/actorsystem_fwd.h>

namespace NKikimr::NPQ {

NActors::IActor* CreatePartitionWriterCacheActor(
    const NActors::TActorId& owner,
    ui32 partition,
    ui64 tabletId,
    const TPartitionWriterOpts& opts);

} // namespace NKikimr::NPQ
