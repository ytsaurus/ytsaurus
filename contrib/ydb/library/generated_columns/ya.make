YQL_LIBRARY()

SRCS(
    row_program.cpp
)

PEERDIR(
    contrib/ydb/core/engine
    contrib/ydb/core/engine/minikql
    contrib/ydb/core/scheme
    library/cpp/random_provider
    library/cpp/time_provider
    yql/essentials/minikql/comp_nodes
    yql/essentials/minikql/computation
    yql/essentials/parser/pg_wrapper/interface
    yql/essentials/providers/common/comp_nodes
    yql/essentials/public/issue
)

END()

RECURSE_FOR_TESTS(ut)
