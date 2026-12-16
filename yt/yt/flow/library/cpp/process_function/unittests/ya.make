GTEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    adapter_test_context.cpp
    async_processor_ut.cpp
    output_system_timestamp_ut.cpp
    graph_ut.cpp
    manual_keyed_state_preload_ut.cpp
    message_trace_context_ut.cpp
    process_function_ut.cpp
    registry_ut.cpp
    source_adapter_ut.cpp
    swift_stable_batch_source_ut.cpp
    transform_ordered_source_adapter_ut.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/common/unittests/mock
    yt/yt/flow/library/cpp/computation
    yt/yt/flow/library/cpp/connectors/queue
    yt/yt/flow/library/cpp/connectors/random
    yt/yt/flow/library/cpp/process_function
    yt/yt/flow/library/cpp/process_function/host
    yt/yt/flow/library/cpp/process_function/testing
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/flow/library/cpp/tables/unittests/mock
    yt/yt/flow/library/cpp/common
    yt/yt/flow/library/cpp/misc
    yt/yt/library/profiling/solomon
    yt/yt/library/query/engine
    yt/yt/client/cache
    yt/yt/client/unittests/mock
    yt/yt/core/http/mock
)

END()
