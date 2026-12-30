GTEST(unittester-job-proxy)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

INCLUDE(${ARCADIA_ROOT}/yt/ya_allocator.inc)

SRCS(
    asan_warning_filter_ut.cpp
    memory_tracker_ut.cpp
    stderr_writer_ut.cpp
)

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

PEERDIR(
    yt/yt/server/job_proxy
)

SIZE(MEDIUM)

END()
