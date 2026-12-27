LIBRARY()

SRCS(
    ru_quoter.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/metering
    contrib/ydb/core/persqueue/common
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/persqueue/public
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/library/actors/core
    contrib/ydb/public/api/protos
)

GENERATE_ENUM_SERIALIZATION(ru_quoter.h)

END()

RECURSE_FOR_TESTS(
    ut
)
