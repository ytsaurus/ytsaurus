GTEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    buffer_state_manager_ut.cpp
    controller_connector_ut.cpp
    file_storage_ut.cpp
    input_buffer_ut.cpp
    job_tracker_ut.cpp
    key_count_job_ut.cpp
    lineage_tracker_ut.cpp
    message_distributor_ut.cpp
    traced_invoker_ut.cpp
)

PEERDIR(
    yt/yt/core/test_framework
    yt/yt/flow/library/cpp/common/unittests/mock
    yt/yt/flow/library/cpp/misc
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/flow/library/cpp/worker
    yt/yt/library/profiling/solomon
)

SIZE(SMALL)

END()
