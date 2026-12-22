LIBRARY()

SRCS(
    aggregated_result.cpp
    archive.cpp
    config_examples.cpp
    service_actor.cpp
)

PEERDIR(
    library/cpp/svnversion
    library/cpp/json
    library/cpp/json/writer
    library/cpp/monlib/service/pages
    library/cpp/time_provider
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/base
    contrib/ydb/core/load_test/blobstorage
    contrib/ydb/core/load_test/common
    contrib/ydb/core/load_test/ddisk
    contrib/ydb/core/load_test/interconnect
    contrib/ydb/core/load_test/keyvalue
    contrib/ydb/core/load_test/kqp
    contrib/ydb/core/load_test/nbs
    contrib/ydb/core/load_test/ycsb
    contrib/ydb/core/protos
    contrib/ydb/library/actors/interconnect
    contrib/ydb/library/mkql_proto/protos
    contrib/ydb/public/lib/base
    contrib/ydb/public/sdk/cpp/src/client/proto
    contrib/ydb/public/sdk/cpp/src/library/operation_id
)

END()

RECURSE_FOR_TESTS(
    blobstorage
    ut
    ut_ycsb
)
