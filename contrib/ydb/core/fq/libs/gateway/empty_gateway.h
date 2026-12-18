#pragma once
#include <contrib/ydb/library/actors/core/actorid.h>
#include <contrib/ydb/library/yql/providers/dq/provider/yql_dq_gateway.h>

namespace NFq {

TIntrusivePtr<NYql::IDqGateway> CreateEmptyGateway(NActors::TActorId runActorId);

}   // namespace NFq
