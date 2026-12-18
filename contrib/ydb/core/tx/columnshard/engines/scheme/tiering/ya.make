LIBRARY()

SRCS(
    tier_info.cpp
    common.cpp
)

PEERDIR(
    yql/essentials/types/dynumber
    contrib/ydb/core/formats/arrow/serializer
    contrib/ydb/core/tx/tiering/tier
)

END()

RECURSE_FOR_TESTS(
    ut
)
