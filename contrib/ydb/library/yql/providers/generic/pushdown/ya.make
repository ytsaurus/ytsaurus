YQL_LIBRARY()

SRCS(
    yql_generic_match_predicate.cpp
)

PEERDIR(
    contrib/ydb/library/yql/providers/generic/connector/api/service/protos
    contrib/ydb/public/api/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
