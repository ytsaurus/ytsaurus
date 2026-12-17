LIBRARY()

SRCS(
    write.cpp
    write_data.cpp
    manager.cpp
    events.cpp
    write_gate.cpp
    write_task.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/tx/data_events
    contrib/ydb/services/metadata
    contrib/ydb/core/tx/columnshard/data_sharing/destination/events
    contrib/ydb/core/tx/columnshard/counters
    contrib/ydb/core/tx/columnshard/overload_manager
    contrib/ydb/core/tx/columnshard/tracing
    contrib/ydb/core/tx/columnshard/data_reader
    contrib/ydb/core/tx/columnshard/transactions/locks
    contrib/ydb/core/tx/columnshard/operations/batch_builder
    contrib/ydb/core/tx/columnshard/operations/slice_builder
    contrib/ydb/core/tx/columnshard/operations/common
    library/cpp/lwtrace
)

END()
