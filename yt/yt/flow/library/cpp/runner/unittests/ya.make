GTEST()

EXPLICIT_DATA()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    companion_profiling_proxy_ut.cpp
    endpoint_provider_ut.cpp
    init_ut.cpp
    node_info_ut.cpp
    root_clients_cache_ut.cpp
    job_proxy_client_ut.cpp
    vanilla_launcher_ut.cpp
    tvm_config_ut.cpp
)

IF (OPENSOURCE)
    SRCS(vanilla_defaults_opensource_ut.cpp)
ELSE()
    SRCS(vanilla_defaults_yandex_ut.cpp)
ENDIF()

PEERDIR(
    library/cpp/testing/common
    yt/yt/core/http
    yt/yt/core/test_framework
    yt/yt/flow/library/cpp/misc/testing
    yt/yt/flow/library/cpp/runner
    yt/yt/library/program
)

SIZE(SMALL)

END()
