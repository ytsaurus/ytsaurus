LIBRARY()

SRCS(
    journal.cpp
    serialization.cpp
)

PEERDIR(
    library/cpp/digest/crc32c
    contrib/ydb/core/base
    contrib/ydb/core/tx/datashard/hnsw/protos
    contrib/ydb/library/nmslib/snapshot_io
)

END()

RECURSE(
    cache
    protos
)
