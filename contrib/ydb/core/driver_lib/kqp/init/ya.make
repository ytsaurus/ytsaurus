LIBRARY()

SRCS(
    initializers.h
    kqp.cpp
)

PEERDIR(
    library/cpp/logger
    contrib/ydb/core/base
    contrib/ydb/core/driver_lib/service_initializer
    contrib/ydb/core/grpc_services
    contrib/ydb/core/kqp
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/common/warmup
    contrib/ydb/core/kqp/compile_service
    contrib/ydb/core/kqp/federated_query
    contrib/ydb/core/kqp/proxy_service
    contrib/ydb/core/kqp/rm_service
    contrib/ydb/core/kqp/runtime/scheduler
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/providers/s3/actors
    contrib/ydb/services/scheme_secret
    yql/essentials/utils/log
    yt/yql/providers/yt/comp_nodes/dq/llvm16
    yt/yql/providers/yt/comp_nodes/llvm16
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
