YQL_LIBRARY()

SRCS(
    column_expressions.cpp
    result.cpp
    events.cpp
)

PEERDIR(
    library/cpp/json
    library/cpp/lwtrace
    contrib/ydb/core/kqp/common/compile_cache
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/protos
    contrib/ydb/core/scheme/protos
    contrib/ydb/core/util
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    contrib/ydb/public/api/protos
    yql/essentials/ast
    yql/essentials/public/issue
)

END()

RECURSE_FOR_TESTS(ut)
