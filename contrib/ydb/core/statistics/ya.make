YQL_LIBRARY()

SRCS(
    events.h
)

PEERDIR(
    util
    contrib/ydb/library/actors/core
    contrib/ydb/library/query_actor
    yql/essentials/core/minsketch
    yql/essentials/core/histogram
    contrib/ydb/core/protos
    contrib/ydb/core/scheme
)

END()

RECURSE(
    aggregator
    common
    database
    service
    ut_common
)

RECURSE_FOR_TESTS(
    aggregator/ut
    database/ut
    service/ut
    ut
)
