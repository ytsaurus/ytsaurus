GTEST()

SRCS(
    dynamic_counters_ut.cpp
)

PEERDIR(
    yt/yql/plugin/native/metrics
    yt/yt/library/profiling/solomon
)

END()
