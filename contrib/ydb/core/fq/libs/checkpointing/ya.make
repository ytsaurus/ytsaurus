LIBRARY()

SRCS(
    checkpoint_coordinator.cpp
    checkpoint_coordinator.h
    checkpoint_id_generator.cpp
    checkpoint_id_generator.h
    pending_checkpoint.cpp
    pending_checkpoint.h
)

PEERDIR(
    library/cpp/threading/future
    contrib/ydb/core/fq/libs/checkpoint_storage/events
    contrib/ydb/core/fq/libs/checkpointing_common
    contrib/ydb/core/fq/libs/config/protos
    contrib/ydb/core/fq/libs/state
    contrib/ydb/library/actors/async
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/dq/actors/compute
    contrib/ydb/library/yql/dq/proto
    yql/essentials/public/issue
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    events
)

RECURSE_FOR_TESTS(
    ut
)
