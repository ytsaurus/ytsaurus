LIBRARY()

SRCS(
    cache.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/scheme
    contrib/ydb/core/tx/datashard/hnsw
    contrib/ydb/core/tx/datashard/hnsw_index
    contrib/ydb/library/actors/core
)

END()
