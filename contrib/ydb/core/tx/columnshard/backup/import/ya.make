LIBRARY()

SRCS(
    GLOBAL session.cpp
    GLOBAL task.cpp
    GLOBAL control.cpp
    import_actor.cpp
)

PEERDIR(
    library/cpp/retry
    contrib/ydb/core/kqp/compute_actor
    contrib/ydb/core/scheme
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/tx/columnshard/backup/import/protos
    contrib/ydb/core/tx/columnshard/bg_tasks
    contrib/ydb/library/signals
)

GENERATE_ENUM_SERIALIZATION(import_actor.h)
GENERATE_ENUM_SERIALIZATION(session.h)

END()

RECURSE_FOR_TESTS(
    ut
)
