LIBRARY()

SRCS(
    deferred_destination_upsert_actor.cpp
    partition_writer.cpp
    partition_writer_cache_actor.cpp
)

PEERDIR(
    contrib/ydb/core/persqueue/common
    contrib/ydb/core/persqueue/deferred_publish
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/persqueue/writer
    contrib/ydb/library/actors/core
)

END()

RECURSE_FOR_TESTS(
    ut
)
