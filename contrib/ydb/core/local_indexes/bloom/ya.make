LIBRARY()

SRCS(
    sizing.cpp
)

PEERDIR(
    contrib/ydb/library/conclusion
)

END()

RECURSE_FOR_TESTS(
    ut
)
