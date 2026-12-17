LIBRARY()

SRCS(
    kqp_node_service.cpp
    kqp_node_state.cpp
    kqp_query_control_plane.cpp
)

PEERDIR(
    contrib/ydb/core/actorlib_impl
    contrib/ydb/core/base
    contrib/ydb/core/cms/console/events
    contrib/ydb/core/kqp/common
    contrib/ydb/core/kqp/compute_actor
    contrib/ydb/core/kqp/counters
    contrib/ydb/core/kqp/runtime/scheduler
    contrib/ydb/core/protos
    contrib/ydb/core/tablet
    contrib/ydb/library/actors/async
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/dq/actors/compute
)

YQL_LAST_ABI_VERSION()

END()
