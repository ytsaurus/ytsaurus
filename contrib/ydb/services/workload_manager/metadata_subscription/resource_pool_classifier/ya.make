LIBRARY()

SRCS(
    GLOBAL behaviour.cpp
    checker.cpp
    fetcher.cpp
    initializer.cpp
    manager.cpp
    object.cpp
    snapshot.cpp
)

PEERDIR(
    library/cpp/json
    contrib/ydb/core/base
    contrib/ydb/core/cms/console/events
    contrib/ydb/core/protos
    contrib/ydb/core/resource_pools
    contrib/ydb/library/query_actor
    contrib/ydb/services/metadata
    contrib/ydb/services/metadata/abstract
    contrib/ydb/services/metadata/initializer
    contrib/ydb/services/metadata/manager
    contrib/ydb/services/workload_manager/actors
    contrib/ydb/services/workload_manager/common
)

YQL_LAST_ABI_VERSION()

END()
