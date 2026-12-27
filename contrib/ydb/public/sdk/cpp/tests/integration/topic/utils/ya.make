LIBRARY()
INCLUDE(${ARCADIA_ROOT}/contrib/ydb/public/sdk/cpp/sdk_common_arcadia.inc)

SRCS(
    describe.cpp
    local_partition.cpp
    managed_executor.cpp
    setup.cpp
    trace.cpp
)

PEERDIR(
    library/cpp/logger
    library/cpp/threading/future
    contrib/ydb/public/sdk/cpp/src/client/topic
    contrib/ydb/public/sdk/cpp/src/library/string_utils/helpers
)

END()
