LIBRARY()

ADDINCL(
    contrib/ydb/library/nmslib/include
)

SRCS(
    hnsw_index.h
    hnsw_index.cpp
    hnsw_index_build_actor.h
    hnsw_memory_tracker.h
    hnsw_memory_tracker.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/tx/datashard/hnsw
    contrib/ydb/library/nmslib
    contrib/ydb/public/api/protos
)

END()
