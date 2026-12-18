LIBRARY()

SRCS(
    appdata.cpp
    helpers.cpp
    runtime.cpp
    services.cpp
    setup.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/subsystem/interface
    contrib/ydb/core/formats
    contrib/ydb/core/node_whiteboard
    contrib/ydb/core/scheme
    contrib/ydb/core/tablet
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/testlib/actors
    contrib/ydb/core/tx/datashard/hnsw/cache
    contrib/ydb/core/tx/scheme_board
    contrib/ydb/library/actors/dnsresolver
    contrib/ydb/library/actors/interconnect
    yql/essentials/minikql/invoke_builtins/llvm16
    yql/essentials/public/udf/service/exception_policy
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(ut)
