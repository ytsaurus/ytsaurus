PROGRAM()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(main.cpp)

PEERDIR(
    yt/yt/flow/library/cpp/companion
    yt/yt/flow/library/cpp/computation
    yt/yt/flow/library/cpp/connectors/queue
    yt/yt/flow/library/cpp/process_function/host
    yt/yt/flow/library/cpp/runner
    yt/yt/flow/tests/companion/all_states_cpp
)

END()
