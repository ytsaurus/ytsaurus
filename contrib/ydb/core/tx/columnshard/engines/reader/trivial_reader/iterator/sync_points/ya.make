LIBRARY()

SRCS(
    abstract.cpp
    result.cpp
    limit.cpp
    aggr.cpp
    distinct_limit.cpp
)

PEERDIR(
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/formats/arrow/filter
    contrib/ydb/core/tx/columnshard/counters
    contrib/ydb/core/tx/columnshard/engines/reader/abstract
)

END()
