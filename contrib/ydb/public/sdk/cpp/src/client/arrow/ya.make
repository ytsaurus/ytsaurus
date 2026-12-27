LIBRARY()
INCLUDE(${ARCADIA_ROOT}/contrib/ydb/public/sdk/cpp/sdk_common_arcadia.inc)

SRCS(
    accessor.cpp
)

PEERDIR(
    contrib/ydb/public/sdk/cpp/src/client/result
)

END()
