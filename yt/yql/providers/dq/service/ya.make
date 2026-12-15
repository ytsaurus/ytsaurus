YQL_LIBRARY()

SRCS(
    grpc_service.cpp
    grpc_session.cpp
    service_node.cpp
    interconnect_helpers.cpp
)

PEERDIR(
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/dnsresolver
    contrib/ydb/library/actors/interconnect
    contrib/ydb/library/grpc/server
    contrib/ydb/library/grpc/server/actors
    contrib/ydb/library/yql/providers/dq/actors
    contrib/ydb/library/yql/providers/dq/api/grpc
    contrib/ydb/library/yql/providers/dq/common
    contrib/ydb/library/yql/providers/dq/counters
    contrib/ydb/library/yql/providers/dq/worker_manager
    contrib/ydb/library/yql/providers/dq/worker_manager/interface
    contrib/ydb/public/api/protos
    library/cpp/build_info
    library/cpp/svnversion
    library/cpp/threading/future
    yql/essentials/providers/common/metrics
    yql/essentials/sql
    yt/yql/providers/dq/actors/execution
    yt/yql/providers/dq/config
    yt/yql/providers/dq/interface
)

END()

RECURSE_FOR_TESTS(
    ut
)
