YQL_LIBRARY()

PEERDIR(
    contrib/ydb/library/conclusion/verify
    contrib/ydb/core/formats/arrow/accessor/abstract
    contrib/ydb/core/formats/arrow/accessor/common
    contrib/ydb/core/formats/arrow/filter
    contrib/ydb/library/formats/arrow
    contrib/ydb/library/formats/arrow/protos
)

SRCS(
    accessor.cpp
    GLOBAL constructor.cpp
    GLOBAL request.cpp
)

END()

RECURSE_FOR_TESTS(
    ut
)
