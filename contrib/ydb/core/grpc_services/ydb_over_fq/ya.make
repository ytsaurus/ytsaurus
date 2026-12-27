YQL_LIBRARY()

SRCS(
    create_session.cpp
    describe_table.cpp
    execute_data_query.cpp
    explain_data_query.cpp
    keep_alive.cpp
    list_directory.cpp
)

PEERDIR(
    library/cpp/retry
    contrib/ydb/core/fq/libs/control_plane_storage
    contrib/ydb/core/fq/libs/events
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/grpc_services/local_grpc
    contrib/ydb/library/actors/core
    contrib/ydb/public/api/protos
    yql/essentials/public/issue
)

END()
