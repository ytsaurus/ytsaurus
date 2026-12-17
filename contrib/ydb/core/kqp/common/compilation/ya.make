YQL_LIBRARY()

SRCS(
    result.cpp
    events.cpp
)

PEERDIR(
    library/cpp/json
    library/cpp/lwtrace
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/protos
    contrib/ydb/core/util
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    yql/essentials/ast
    yql/essentials/public/issue
)

END()
