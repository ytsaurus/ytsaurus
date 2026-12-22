LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    bootstrap.cpp
    config.cpp
    program.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/agent
    yt/yt/library/cypress_election
    yt/yt/library/fusion
    yt/yt/library/monitoring
    yt/yt/library/profiling
    yt/yt/library/profiling/solomon
    yt/yt/library/program
    yt/yt/client
    yt/yt/core
    library/cpp/yt/memory
)

END()
