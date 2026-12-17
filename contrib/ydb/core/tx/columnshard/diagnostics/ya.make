LIBRARY()

SRCS(
    scan_diagnostics_actor.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    contrib/proto/opentelemetry
    contrib/ydb/core/base/generated
    contrib/ydb/core/control/lib/generated
    contrib/ydb/core/tx/columnshard/engines/protos  # stopgap: columnshard_private_events.h transitively requires engines/protos; direct columnshard dep would create a cycle
    contrib/ydb/library/aclib/protos
    contrib/ydb/library/actors/core
    yql/essentials/public/issue/protos
)

RESOURCE(
    scan-trace-viz.js scan-trace-viz.js
    viz-global.js viz-global.js
    plotly-2.35.2.min.js plotly-2.35.2.min.js
)

END()
