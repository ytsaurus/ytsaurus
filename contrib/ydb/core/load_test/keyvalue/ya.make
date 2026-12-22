LIBRARY()

SRCS(
    ../keyvalue_write.cpp
)

PEERDIR(
    library/cpp/histogram/hdr
    library/cpp/monlib/service/pages
    library/cpp/time_provider
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/base
    contrib/ydb/core/blobstorage/pdisk
    contrib/ydb/core/control/lib
    contrib/ydb/core/keyvalue
    contrib/ydb/core/load_test/common
)

END()
