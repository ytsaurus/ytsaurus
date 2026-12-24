GTEST(unittester-exec-node)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

ALLOCATOR(TCMALLOC)

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

PEERDIR(
    yt/yt/server/lib/nbd/memory
    yt/yt/server/node
    yt/yt/server/tools

    yt/yt/ytlib/test_framework
    yt/yt/core/test_framework
)

SRCS(
    gpu_manager_ut.cpp
    pending_downloads_tracker_ut.cpp
)

DEPENDS(
    yt/yt/server/tools/bin
)

EXPLICIT_DATA()

IF (NOT OPENSOURCE)
    INCLUDE(ya_non_opensource.inc)
ENDIF()

TAG(
    ya:yt
    ya:fat
    ya:large_tests_on_single_slots
    ya:strip_global_resources
)

ENV(ASAN_OPTIONS="detect_leaks=0")

INCLUDE(${ARCADIA_ROOT}/yt/yt/tests/integration/yt_spec.inc)

SIZE(LARGE)

DATA(arcadia/yt/yt/server/node/exec_node/unittests/testdata)

END()
