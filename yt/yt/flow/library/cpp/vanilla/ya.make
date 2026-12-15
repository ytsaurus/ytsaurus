LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    current_operation.cpp
    files.cpp
    pipeline_ui_link_provider.cpp
    spec.cpp
)

IF (OPENSOURCE)
    SRCS(pipeline_ui_link_provider_opensource.cpp)
ELSE()
    INCLUDE(ya_non_opensource.inc)
ENDIF()

PEERDIR(
    yt/yt/flow/library/cpp/native_client
    yt/yt/client
    yt/yt/client/cache
    yt/yt/library/auth
    yt/yt/core
    yt/yt/core/http
    library/cpp/digest/md5
    library/cpp/string_utils/quote
)

END()

RECURSE_FOR_TESTS(unittests)
