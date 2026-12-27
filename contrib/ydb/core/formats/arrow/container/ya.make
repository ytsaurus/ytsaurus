RECURSE(
    filterable
)

YQL_LIBRARY()

PEERDIR(
    contrib/ydb/library/conclusion/verify
    contrib/libs/apache/arrow
    contrib/ydb/library/accessor
    contrib/ydb/library/actors/core
    contrib/ydb/library/conclusion
    contrib/ydb/library/formats/arrow
)

SRCS(
    container.cpp
)

END()
