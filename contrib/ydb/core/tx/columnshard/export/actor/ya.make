LIBRARY()

SRCS(
    export_actor.cpp
)

PEERDIR(
    contrib/ydb/core/tx/columnshard/blobs_action/abstract
    contrib/ydb/library/actors/core
    contrib/ydb/library/signals
    contrib/ydb/core/tx/columnshard/engines/writer
    contrib/ydb/core/kqp/compute_actor
)

GENERATE_ENUM_SERIALIZATION(export_actor.h)

END()

RECURSE_FOR_TESTS(
    ut
)
