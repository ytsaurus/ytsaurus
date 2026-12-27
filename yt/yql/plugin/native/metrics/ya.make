LIBRARY()

SRCS(
    dynamic_counters.cpp
)

PEERDIR(
    library/cpp/monlib/dynamic_counters
    yt/yt/library/profiling
)

END()

RECURSE_FOR_TESTS(
    ut
)
