LIBRARY()

SRCS(
    GLOBAL constructor.cpp
    GLOBAL meta.cpp
    const.cpp
)

PEERDIR(
    contrib/ydb/core/local_indexes/bloom
    contrib/ydb/core/protos
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/tx/columnshard/engines/storage/indexes/portions
    contrib/ydb/core/tx/columnshard/engines/scheme
    contrib/ydb/core/tx/columnshard/engines/storage/indexes/helper
    contrib/ydb/core/tx/columnshard/engines/storage/indexes/bits_storage
)

END()

RECURSE_FOR_TESTS(ut)
