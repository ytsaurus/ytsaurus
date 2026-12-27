LIBRARY()

SRCS(
    initializers.h
    workload_manager.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/driver_lib/service_initializer
    contrib/ydb/library/actors/core
    contrib/ydb/services/workload_manager
    contrib/ydb/services/workload_manager/actors
    contrib/ydb/services/workload_manager/service
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
