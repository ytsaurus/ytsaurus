LIBRARY()

SRCS(
    common.cpp
    mutation_actor.cpp
    query_actor.cpp
    rpc_udf.cpp
    table_query.cpp
)

PEERDIR(
    contrib/ydb/public/lib/udf/manifest
    library/cpp/digest/md5
    library/cpp/json
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/grpc_streaming
    contrib/ydb/core/protos
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/library/actors/core
    contrib/ydb/library/aclib
    contrib/ydb/library/services
    contrib/ydb/library/sql_identifier
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/client/resources
    contrib/ydb/services/metadata/request
    contrib/ydb/services/udf_store
    contrib/ydb/services/udf_store/compile_controller/protos
    contrib/ydb/services/udf_store/wasm
    contrib/ydb/services/udf_store/metadata_subscription
)

END()
