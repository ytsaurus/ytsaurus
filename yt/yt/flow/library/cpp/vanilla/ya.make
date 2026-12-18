LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    current_operation.cpp
    files.cpp
    spec.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/common
    yt/yt/flow/library/cpp/native_client
    yt/yt/client
    yt/yt/client/cache
    yt/yt/library/auth
    yt/yt/core
    library/cpp/digest/md5
)

END()

RECURSE_FOR_TESTS(unittests)
