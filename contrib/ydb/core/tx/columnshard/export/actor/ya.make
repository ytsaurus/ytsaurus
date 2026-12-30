LIBRARY()

SRCS(
    export_actor.cpp
)

PEERDIR(
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/tx/columnshard/bg_tasks/events
    contrib/ydb/core/tx/columnshard/blobs_action/abstract
    contrib/ydb/core/tx/columnshard/engines/writer
    contrib/ydb/core/tx/columnshard/export/session
    contrib/ydb/library/actors/core
    contrib/ydb/library/signals
)

GENERATE_ENUM_SERIALIZATION(export_actor.h)

END()

RECURSE_FOR_TESTS(
    ut
)
