LIBRARY()

SRCS(
    http_proxy.cpp
    initializers.h
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/driver_lib/service_initializer
    contrib/ydb/core/http_proxy
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
