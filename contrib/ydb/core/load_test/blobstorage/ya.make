LIBRARY()

SRCS(
    ../group_write.cpp
    ../pdisk_log.cpp
    ../pdisk_read.cpp
    ../pdisk_write.cpp
    ../vdisk_write.cpp
)

PEERDIR(
    library/cpp/monlib/service/pages
    library/cpp/time_provider
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/backpressure
    contrib/ydb/core/blobstorage/base
    contrib/ydb/core/blobstorage/pdisk
    contrib/ydb/core/blobstorage/vdisk/common
    contrib/ydb/core/control/lib
    contrib/ydb/core/jaeger_tracing
    contrib/ydb/core/load_test/common
    contrib/ydb/core/util
    contrib/ydb/library/actors/util
    contrib/ydb/library/yverify_stream
)

END()

RECURSE_FOR_TESTS(
    ut
)
