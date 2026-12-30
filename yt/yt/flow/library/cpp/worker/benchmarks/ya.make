G_BENCHMARK()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

ALLOCATOR(TCMALLOC)

SRCS(
    input_buffer_bench.cpp
    message_distributor_bench.cpp
    ordering_bench.cpp
)

PEERDIR(
    library/cpp/testing/common
    yt/yt/flow/library/cpp/worker
)

SIZE(MEDIUM)

END()

RECURSE(
    push_messages
)
