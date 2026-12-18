LIBRARY()


SRCS(
    abstract.cpp
    GLOBAL sub_column.cpp
    GLOBAL default.cpp
)

PEERDIR(
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/protos
    contrib/ydb/core/formats/arrow/accessor/sub_columns
    contrib/ydb/core/tx/columnshard/engines/scheme/indexes/abstract
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
