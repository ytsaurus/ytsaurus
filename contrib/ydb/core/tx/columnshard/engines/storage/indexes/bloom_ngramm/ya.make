LIBRARY()

SRCS(
    GLOBAL constructor.cpp
    GLOBAL meta.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/formats/arrow/hash
    contrib/ydb/core/local_indexes/bloom
    contrib/ydb/core/tx/columnshard/engines/storage/indexes/portions
    contrib/ydb/core/tx/columnshard/engines/storage/indexes/helper
    contrib/ydb/core/tx/columnshard/engines/storage/indexes/bits_storage
    contrib/ydb/core/tx/columnshard/engines/storage/indexes/skip_index
    contrib/ydb/library/conclusion
)

END()

RECURSE_FOR_TESTS(ut)
