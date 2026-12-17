LIBRARY()

SRCS(
    source.cpp
    constructor.cpp
    metadata.cpp
    GLOBAL schema.cpp
)

PEERDIR(
    contrib/ydb/core/tx/columnshard/engines/reader/common_reader/iterator
    contrib/ydb/core/tx/tiering/tier
)

END()
