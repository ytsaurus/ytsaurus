YQL_LIBRARY()

SRCS(
    cpu_quota_manager.cpp
    events.cpp
    helpers.cpp
)

PEERDIR(

    contrib/ydb/core/base
    contrib/ydb/core/resource_pools
    contrib/ydb/core/scheme


    contrib/ydb/library/actors/core

    contrib/ydb/public/sdk/cpp/src/client/types

    library/cpp/retry
)

END()

RECURSE_FOR_TESTS(
    ut
)
