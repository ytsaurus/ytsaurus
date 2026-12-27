GTEST()

IF (OS_LINUX AND SANITIZER_TYPE != "memory")

REQUIREMENTS(cpu:6)

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/contrib/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    port_manager.cpp
    rdma_send_receive_ut.cpp
    rdma_xdc_ut.cpp
    sync_actor_ut.cpp
)

PEERDIR(
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/interconnect
    contrib/ydb/library/actors/interconnect/ut/protos
    contrib/ydb/library/actors/interconnect/ut/lib
    contrib/ydb/library/actors/interconnect/rdma/ut/utils
    contrib/ydb/library/actors/testlib
)

ENDIF()

END()
