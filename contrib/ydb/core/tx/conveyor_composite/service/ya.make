LIBRARY()

GENERATE_ENUM_SERIALIZATION_WITH_HEADER(work_status.h)

SRCS(
    worker.cpp
    service.cpp
    process.cpp
    common.cpp
    manager.cpp
    workers_pool.cpp
    category.cpp
    scope.cpp
    counters.cpp
    events.cpp
    query.cpp
)

PEERDIR(
    contrib/ydb/core/cms/console
    contrib/ydb/core/config/validation
    contrib/ydb/core/kqp/runtime
    contrib/ydb/core/protos
    contrib/ydb/core/tx/conveyor_composite/tracing
    contrib/ydb/core/tx/conveyor_composite/usage
    contrib/ydb/library/actors/async
    contrib/ydb/library/yql/dq/actors/compute
)

END()
