YQL_LIBRARY()

SRCS(
    discovery.cpp
)

PEERDIR(
    library/cpp/digest/md5
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/base
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/library/actors/core
    contrib/ydb/public/api/protos
)

END()

RECURSE_FOR_TESTS(ut)
