LIBRARY()

SRCS(
    background_controller.cpp
    counters_manager.cpp
    blobs_manager.cpp
    column_tables.cpp
    columnshard.cpp
    common_data.cpp
    engine_logs.cpp
    histogram_borders.cpp
    indexation.cpp
    req_tracer.cpp
    scan.cpp
    splitter.cpp
    portions.cpp
    writes_monitor.cpp
    portion_index.cpp
    duplicate_filtering.cpp
    error_collector.cpp
    startup_timeline.cpp
)

PEERDIR(
    library/cpp/monlib/dynamic_counters
    contrib/ydb/core/tx/columnshard/counters/aggregation
    contrib/ydb/library/signals
    contrib/ydb/core/base
    contrib/ydb/library/actors/core
    contrib/ydb/core/kqp/compute_actor
    contrib/ydb/core/tx/columnshard/tracing
)

GENERATE_ENUM_SERIALIZATION_WITH_HEADER(columnshard.h)
GENERATE_ENUM_SERIALIZATION(scan.h)

END()
