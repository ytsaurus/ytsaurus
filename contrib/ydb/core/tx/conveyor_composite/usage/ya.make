LIBRARY()

SRCS(
    events.cpp
    service.cpp
    common.cpp
)

PEERDIR(
    contrib/ydb/core/kqp/runtime/scheduler
    contrib/ydb/core/protos
    contrib/ydb/core/resource_pools
    contrib/ydb/core/tx/conveyor/usage
    contrib/ydb/core/tx/conveyor_composite/common
    contrib/ydb/core/tx/conveyor_composite/common/config
    contrib/ydb/library/actors/core
    contrib/ydb/services/metadata/request
)

END()
