YQL_LIBRARY()

PEERDIR(
    contrib/libs/apache/arrow
    contrib/ydb/core/formats/arrow/common
    contrib/ydb/core/formats/arrow/switch
    contrib/ydb/library/actors/core
    contrib/ydb/library/services
    contrib/ydb/library/formats/arrow/hash
)

SRCS(
    calcer.cpp
)

END()

