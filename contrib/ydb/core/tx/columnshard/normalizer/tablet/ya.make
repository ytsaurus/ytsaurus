LIBRARY()

SRCS(
    GLOBAL gc_counters.cpp
    GLOBAL broken_txs.cpp
    GLOBAL clean_orphaned_operations.cpp
)

PEERDIR(
    contrib/ydb/core/tx/columnshard/normalizer/abstract
    contrib/ydb/core/tx/columnshard/blobs_action
)

END()
