YQL_LIBRARY()

SRCS(
    service.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/library/actors/core
    contrib/ydb/services/metadata/abstract
    contrib/ydb/services/metadata/manager
)

END()

RECURSE(
    initializer
    optimization
    secret
)
