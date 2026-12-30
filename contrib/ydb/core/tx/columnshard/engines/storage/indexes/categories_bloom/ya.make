LIBRARY()

SRCS(
    GLOBAL constructor.cpp
    GLOBAL meta.cpp
    header.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/local_indexes/bloom
    contrib/ydb/core/tx/columnshard/engines/protos
    contrib/ydb/core/tx/columnshard/engines/storage/indexes/helper
    contrib/ydb/core/tx/columnshard/engines/storage/indexes/portions
)

END()
