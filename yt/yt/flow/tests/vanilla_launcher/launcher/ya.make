PROGRAM()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    main.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/runner/no_engine
    yt/yt/client
    yt/yt/library/program
    yt/yt/core
)

END()
