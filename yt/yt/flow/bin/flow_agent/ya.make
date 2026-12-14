PROGRAM()

SET(FLOW_CMAKE_TARGET_NAME flow_agent)

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    main.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/agent_server
)

END()

IF (NOT OPENSOURCE)
    RECURSE(
        yt_sync
    )
ENDIF()
