#pragma once

#include <contrib/ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io.h>
#include <contrib/ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io_factory.h>

namespace NYql::NDq {
void RegisterDqSourceKikimrLookupProviderFactories(TDqAsyncIoFactory& factory);
}   // namespace NYql::NDq
