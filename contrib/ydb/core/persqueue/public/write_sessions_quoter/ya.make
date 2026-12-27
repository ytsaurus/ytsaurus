LIBRARY()

SRCS(
    quoter.cpp
)

PEERDIR(
    library/cpp/containers/absl
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/util
    contrib/ydb/library/actors/core
)

END()

RECURSE_FOR_TESTS(
    ut
)
