LIBRARY()

SRCS(
    grpc.cpp
    initializers.h
    udf_store.cpp
    ydb_udf.cpp
    ydb_udf.h
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/driver_lib/service_initializer
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/grpc_services/counters
    contrib/ydb/core/grpc_streaming
    contrib/ydb/core/kqp/common/dynamic_function_registry
    contrib/ydb/core/mind
    contrib/ydb/core/protos
    contrib/ydb/core/tablet
    contrib/ydb/core/udf_api
    contrib/ydb/library/actors/core
    contrib/ydb/library/grpc/server
    contrib/ydb/public/api/grpc
    contrib/ydb/public/api/protos
    contrib/ydb/services/udf_store
    contrib/ydb/services/udf_store/compile_controller
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
