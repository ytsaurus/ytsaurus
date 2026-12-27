RECURSE(
    arrow
)

LIBRARY()

PEERDIR(
    contrib/ydb/library/conclusion/verify
    contrib/ydb/core/scheme
)

SRCS(
    clickhouse_block.h
    clickhouse_block.cpp
    factory.h
)

END()
