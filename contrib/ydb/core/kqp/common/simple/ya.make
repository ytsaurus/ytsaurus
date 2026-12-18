YQL_LIBRARY()

SRCS(
    helpers.cpp
    kqp_event_ids.cpp
    query_id.cpp
    reattach.cpp
    services.cpp
    session_id.cpp
    settings.cpp
    temp_tables.cpp
)

PEERDIR(
    contrib/libs/protobuf
    library/cpp/cgiparam
    library/cpp/string_utils/base64
    library/cpp/uri
    contrib/ydb/core/base
    contrib/ydb/core/protos
    yql/essentials/ast
    contrib/ydb/library/yql/dq/actors
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/library/operation_id/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
