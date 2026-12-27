LIBRARY()

SRCS(
    verify.cpp
)

PEERDIR(
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/struct_log
    contrib/ydb/library/conclusion
    contrib/ydb/library/services
)

END()

RECURSE_FOR_TESTS(
    ut
)
