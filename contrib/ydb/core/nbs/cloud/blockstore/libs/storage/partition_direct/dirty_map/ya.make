LIBRARY()

GENERATE_ENUM_SERIALIZATION(ddisk_state.h)
GENERATE_ENUM_SERIALIZATION(dirty_map.h)
GENERATE_ENUM_SERIALIZATION(inflight_info.h)

SRCS(
    block_field_serializer.cpp
    ddisk_state.cpp
    dirty_map.cpp
    hints.cpp
    inflight_info.cpp
    mon_model.cpp
    range_locker.cpp
)

PEERDIR(
    contrib/ydb/core/nbs/cloud/blockstore/libs/common
    contrib/ydb/core/nbs/cloud/blockstore/libs/common/memory
    contrib/ydb/core/nbs/cloud/blockstore/libs/common/block_range
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/protos

    library/cpp/threading/future
)

END()

RECURSE_FOR_TESTS(
    ut
)
