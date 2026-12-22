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
    contrib/libs/protobuf
    library/cpp/json
    library/cpp/json/writer
    contrib/ydb/core/base
    contrib/ydb/library/accessor
    contrib/ydb/library/actors/core
    contrib/ydb/public/api/protos
    yql/essentials/core/expr_nodes
)

END()
