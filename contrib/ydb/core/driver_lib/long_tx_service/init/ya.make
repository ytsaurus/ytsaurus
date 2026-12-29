LIBRARY()

SRCS(
    initializers.h
    long_tx_service.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/driver_lib/service_initializer
    contrib/ydb/core/tx/long_tx_service
    contrib/ydb/core/tx/long_tx_service/public
    contrib/ydb/library/actors/core
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
