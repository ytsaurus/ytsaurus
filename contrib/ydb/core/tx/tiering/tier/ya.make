LIBRARY()

SRCS(
    object.cpp
    identifier.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/util/s3_uri
    contrib/ydb/core/protos
    contrib/ydb/library/conclusion
    contrib/ydb/services/metadata/secret/accessor
    contrib/restricted/aws/aws-crt-cpp
)

END()
