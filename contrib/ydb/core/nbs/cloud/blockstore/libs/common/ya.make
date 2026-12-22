LIBRARY()

SRCS(
    block_checksums.cpp
    printable_params.cpp
    thread_checker.cpp
)

PEERDIR(
    contrib/libs/xxhash
    contrib/ydb/core/nbs/cloud/blockstore/libs/common/memory
    contrib/ydb/core/nbs/cloud/blockstore/libs/common/block_range
    contrib/ydb/core/nbs/cloud/storage/core/libs/common
    contrib/ydb/core/nbs/cloud/storage/core/libs/coroutine
    library/cpp/lwtrace
    util
)

END()

RECURSE(
    block_range
    memory
)

RECURSE_FOR_TESTS(
    ut
)
