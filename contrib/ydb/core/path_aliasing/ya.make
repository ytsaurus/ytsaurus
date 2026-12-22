LIBRARY()

SRCS(
    path_normalizer.cpp
)

PEERDIR(
    library/cpp/monlib/dynamic_counters
    contrib/ydb/core/base
    contrib/ydb/core/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
