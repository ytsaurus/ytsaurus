LIBRARY()

SRCS(
    ydb_clickhouse_internal.cpp
    ydb_debug.cpp
    ydb_dummy.cpp
    ydb_export.cpp
    ydb_import.cpp
    ydb_logstore.cpp
    ydb_operation.cpp
    ydb_query.cpp
    ydb_scheme.cpp
    ydb_secret.cpp
    ydb_scripting.cpp
    ydb_table.cpp
    ydb_udf.cpp
    ydb_object_storage.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/grpc_services/counters
    contrib/ydb/core/grpc_streaming
    # UDF RPC implementations declared in core/grpc_services/service_udf.h.
    contrib/ydb/core/udf_api
    contrib/ydb/library/actors/core
    contrib/ydb/library/grpc/server
    contrib/ydb/public/api/grpc
    contrib/ydb/public/api/grpc/draft
    contrib/ydb/public/api/protos
)

END()

RECURSE_FOR_TESTS(
    backup_ut
    discovery_ut
    table_checksum_ut
    table_split_ut
    ut
)
