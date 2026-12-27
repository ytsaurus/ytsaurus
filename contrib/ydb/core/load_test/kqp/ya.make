LIBRARY()

SRCS(
    ../kqp.cpp
    ../yql_single_query.cpp
    ../yql_single_query.h
)

PEERDIR(
    library/cpp/histogram/hdr
    library/cpp/monlib/service/pages
    library/cpp/time_provider
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/base
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/load_test/common
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
    contrib/ydb/library/workload/abstract
    contrib/ydb/library/workload/kv
    contrib/ydb/library/workload/stock
    contrib/ydb/public/sdk/cpp/src/client/proto
    contrib/ydb/public/sdk/cpp/src/library/operation_id
)

END()
