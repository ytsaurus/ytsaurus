LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    batch_callbacks.cpp
    codec.cpp
    companion_main.cpp
    companion_service.cpp
    config.cpp
    job.cpp
    job_registry.cpp
    monitoring.cpp
    output_collector.cpp
    pipeline.cpp
    profiling.cpp
    resource_store.cpp
    runtime_context.cpp
    runtime_init_context.cpp
    server.cpp
    server_context.cpp
    state_store.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/companion/client
    yt/yt/flow/library/cpp/computation
    yt/yt/flow/library/cpp/process_function/host
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/library/profiling/solomon
    yt/yt/library/program

    yt/yt/build
    yt/yt/core/http
    yt/yt/core/https
)

IF (OS_LINUX)
    PEERDIR(
        yt/yt/library/ytprof
        yt/yt/library/ytprof/http
    )
ENDIF()

END()

RECURSE_FOR_TESTS(
    benchmarks
    unittest
)
