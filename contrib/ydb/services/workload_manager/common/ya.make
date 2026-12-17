YQL_LIBRARY()

SRCS(
    cpu_quota_manager.cpp
    events.cpp
    helpers.cpp
    service_id.cpp
)

PEERDIR(
    library/cpp/monlib/dynamic_counters
    library/cpp/retry
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/resource_pools
    contrib/ydb/core/scheme
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/library/actors/core
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/client/types
    yql/essentials/public/issue
)

END()

RECURSE_FOR_TESTS(
    ut
)
