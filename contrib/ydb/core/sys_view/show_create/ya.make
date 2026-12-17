YQL_LIBRARY()

SRCS(
    create_external_table_formatter.cpp
    show_create.cpp
)

PEERDIR(
    library/cpp/json
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/runtime/common
    contrib/ydb/core/protos
    contrib/ydb/core/sys_view/common
    contrib/ydb/core/sys_view/scan
    contrib/ydb/core/sys_view/show_create/formatters
    contrib/ydb/core/tx/columnshard/engines/scheme/defaults/protos
    contrib/ydb/core/tx/schemeshard
    contrib/ydb/core/tx/sequenceproxy
    contrib/ydb/core/tx/tx_proxy
    contrib/ydb/core/ydb_convert
    contrib/ydb/library/actors/core
    contrib/ydb/public/api/protos
    contrib/ydb/public/lib/ydb_cli/dump/util
)

END()

RECURSE(
    formatters
)
