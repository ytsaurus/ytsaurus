GTEST()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    file_storage_ut.cpp
)

PEERDIR(
    yt/yt/core/test_framework
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/flow/library/cpp/file_storage
    yt/yt/library/process
)

END()
