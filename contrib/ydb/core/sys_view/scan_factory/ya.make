YQL_LIBRARY()

SRCS(
    scan_factory.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/protos
    contrib/ydb/core/scheme
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    yql/essentials/public/issue
)

END()

RECURSE_FOR_TESTS(
    ut
)
