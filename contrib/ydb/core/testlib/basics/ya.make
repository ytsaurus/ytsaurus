LIBRARY()

SRCS(
    appdata.cpp
    helpers.cpp
    runtime.cpp
    services.cpp
)

PEERDIR(
    library/cpp/regex/pcre
    library/cpp/testing/unittest
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage
    contrib/ydb/core/blobstorage/crypto
    contrib/ydb/core/blobstorage/nodewarden
    contrib/ydb/core/blobstorage/pdisk
    contrib/ydb/core/blobstorage/subsystem
    contrib/ydb/core/blobstorage/subsystem/mock
    contrib/ydb/core/client/server
    contrib/ydb/core/control
    contrib/ydb/core/formats
    # Link counters used by SchemeShard and KQP runtime; a reverse PEERDIR would form a cycle.
    contrib/ydb/core/kqp/counters
    contrib/ydb/core/mind
    contrib/ydb/core/node_whiteboard
    contrib/ydb/core/quoter
    contrib/ydb/core/statistics/service
    contrib/ydb/core/sys_view
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/testlib/actors
    contrib/ydb/core/testlib/basics/core
    contrib/ydb/core/tx/columnshard
    contrib/ydb/core/tx/general_cache
    contrib/ydb/core/tx/scheme_board
    contrib/ydb/core/tx/schemeshard
    contrib/ydb/core/tx/schemeshard/sql_backup/impl
    contrib/ydb/core/util
    contrib/ydb/library/actors/dnsresolver
    contrib/ydb/library/keys
    contrib/ydb/services/kesus
    contrib/ydb/services/persqueue_cluster_discovery
    contrib/ydb/services/ydb
    yql/essentials/minikql/invoke_builtins/llvm16
    yql/essentials/public/udf/service/exception_policy
    yt/yql/providers/yt/comp_nodes/dq/llvm16
    yt/yql/providers/yt/comp_nodes/llvm16
)

YQL_LAST_ABI_VERSION()

IF (GCC)
    CFLAGS(
        -fno-devirtualize-speculatively
    )
ENDIF()

END()

RECURSE(
    core
    default
    pg
)
