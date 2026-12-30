#pragma once

#include <contrib/ydb/core/kqp/runtime/common/kqp_compute_context.h>

#include <contrib/ydb/core/protos/sys_view_types.pb.h>
#include <contrib/ydb/library/aclib/aclib.h>
#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/actorid.h>

namespace NKikimr::NSysView {

THolder<NActors::IActor> CreateCompileCacheQueriesScan(const NActors::TActorId& ownerId, ui32 scanId,
    const TString& database, const NKikimrSysView::TSysViewDescription& sysViewInfo,
    const TTableRange& tableRange, const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken);

} // NKikimr::NSysView
