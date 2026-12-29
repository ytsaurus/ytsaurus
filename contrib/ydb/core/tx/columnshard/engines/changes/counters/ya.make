LIBRARY()

SRCS(
    general.cpp
    changes.cpp
)

PEERDIR(
    library/cpp/containers/concurrent_hash
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/tx/columnshard/blobs_action/counters
    contrib/ydb/library/signals
)

GENERATE_ENUM_SERIALIZATION(changes.h)

END()
