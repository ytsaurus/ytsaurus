LIBRARY()
INCLUDE(${ARCADIA_ROOT}/contrib/ydb/public/sdk/cpp/sdk_common_arcadia.inc)

SRCS(
    iam.h
)

PEERDIR(
    contrib/ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/iam_private/common
    contrib/ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/iam/common
)

END()
