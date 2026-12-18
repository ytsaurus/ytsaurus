YQL_LIBRARY()

SRCS(
    common.cpp
    decoder.cpp
    events.cpp
    fetcher.cpp
    initialization.cpp
    kqp_common.cpp
    parsing.cpp
    request_features.cpp
)

GENERATE_ENUM_SERIALIZATION(kqp_common.h)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/library/accessor
    contrib/ydb/library/actors/core
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/client/resources
    yql/essentials/core/expr_nodes
)

END()
