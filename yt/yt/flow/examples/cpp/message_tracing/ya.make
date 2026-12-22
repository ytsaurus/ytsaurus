PROGRAM()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    main.cpp
)

PEERDIR(
    yt/yt/flow/examples/cpp/message_tracing/lib
    yt/yt/flow/library/cpp/computation
    yt/yt/flow/library/cpp/connectors/queue
    yt/yt/flow/library/cpp/process_function/host
    yt/yt/flow/library/cpp/runner
)

END()

RECURSE_FOR_TESTS(
    test
    unittest
)
