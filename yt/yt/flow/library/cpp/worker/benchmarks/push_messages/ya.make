PROGRAM(push-messages-bench)

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

ALLOCATOR(TCMALLOC_256K)

SRCS(
    main.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/worker/no_engine
)

END()
