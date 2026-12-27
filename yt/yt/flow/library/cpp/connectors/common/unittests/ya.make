GTEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    ordered_batching_async_sink_ut.cpp
    ordered_delivery_queue_ut.cpp
    ordered_source_ut.cpp
    reconfigure_ut.cpp
    sync_replica_ut.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/connectors/common
    yt/yt/flow/library/cpp/common/unittests/mock
    yt/yt/flow/library/cpp/status_profiler
)

SIZE(SMALL)

END()
