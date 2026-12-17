LIBRARY()

SRCS(
    blockstore_facade.cpp
    partition_registry.cpp
)

PEERDIR(
    contrib/ydb/core/nbs/cloud/blockstore/libs/common
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/model
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/model/nbs1_compat
    contrib/ydb/core/nbs/cloud/blockstore/libs/service
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/session
    library/cpp/logger
    library/cpp/threading/hot_swap
    contrib/ydb/core/protos
    contrib/ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service
    contrib/ydb/core/nbs/cloud/storage/core/libs/common
    contrib/ydb/core/nbs/cloud/storage/core/libs/diagnostics
)

END()

RECURSE_FOR_TESTS(
    ut
)
