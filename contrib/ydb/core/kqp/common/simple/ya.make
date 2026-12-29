YQL_LIBRARY()

SRCS(
    current_query_stats.h
    helpers.cpp
    kqp_compute_column.h
    kqp_event_ids.cpp
    mvcc_version.h
    query_id.cpp
    reattach.cpp
    services.cpp
    session_id.cpp
    settings.cpp
    table_bindings.cpp
    temp_tables.cpp
    tx_request.h
    user_request_context.cpp
    user_request_context.h
)

PEERDIR(
    contrib/libs/protobuf
    library/cpp/cgiparam
    library/cpp/json
    library/cpp/string_utils/base64
    library/cpp/uri
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/resource_pools
    contrib/ydb/core/scheme
    contrib/ydb/core/tablet_flat/base
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/dq/actors
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/library/operation_id/protos
    yql/essentials/ast
    yql/essentials/core/pg_settings
)

END()

RECURSE_FOR_TESTS(
    ut
)
