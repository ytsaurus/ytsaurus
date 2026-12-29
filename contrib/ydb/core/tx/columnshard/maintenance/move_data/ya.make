LIBRARY()

SRCS(
    coordinator.cpp
    portion_queue.cpp
    scan.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/tablet
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/tx/columnshard/blobs_action/storages_manager
    contrib/ydb/core/tx/columnshard/counters
    contrib/ydb/core/tx/columnshard/engines
    contrib/ydb/core/tx/columnshard/hooks/abstract
    contrib/ydb/core/tx/columnshard/data_accessor/cache_policy
    contrib/ydb/core/tx/columnshard/engines/storage/actualizer/move
    contrib/ydb/core/tx/general_cache/usage
    contrib/ydb/library/actors/core
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
