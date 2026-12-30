LIBRARY()

SRCS(
    s3_uri.cpp
)

PEERDIR(
    library/cpp/uri
    contrib/ydb/core/protos
    contrib/ydb/library/accessor
    contrib/ydb/library/conclusion
)

END()

RECURSE_FOR_TESTS(
    ut
)
