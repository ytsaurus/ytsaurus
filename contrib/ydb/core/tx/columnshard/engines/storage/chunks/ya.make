LIBRARY()

SRCS(
    data.cpp
    column.cpp
    chunked_array_serialized.cpp
)

PEERDIR(
    contrib/ydb/core/tx/columnshard/splitter/abstract
    contrib/ydb/core/tx/columnshard/splitter
    contrib/ydb/core/tx/columnshard/engines/scheme/versions
    contrib/ydb/core/tx/columnshard/engines/portions
    contrib/ydb/core/tx/columnshard/counters
    contrib/ydb/library/formats/arrow/splitter
)

END()

RECURSE_FOR_TESTS(
    ut
)
