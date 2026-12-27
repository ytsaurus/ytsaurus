UNITTEST_FOR(contrib/ydb/library/conclusion/verify)

SIZE(SMALL)

SRCS(
    verify_ut.cpp
)

PEERDIR(
    library/cpp/logger
    contrib/ydb/library/actors/testlib
)

END()
