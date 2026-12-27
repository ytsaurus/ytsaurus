LIBRARY()

SRCS(
    sql_backup.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/tx/schemeshard/sql_backup
    contrib/ydb/core/ydb_convert
    contrib/ydb/public/api/protos
    contrib/ydb/public/lib/ydb_cli/dump/util
    contrib/ydb/public/sdk/cpp/src/client/draft
    yql/essentials/public/issue
)

END()
