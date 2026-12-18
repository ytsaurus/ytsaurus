UNITTEST_FOR(contrib/ydb/core/base)

FORK_SUBTESTS()
SIZE(MEDIUM)

PEERDIR(
    contrib/ydb/core/scheme
    contrib/ydb/library/actors/testlib
)

SRCS(
    statestorage_proxy_ut.cpp
)

END()
