LIBRARY()

SRCS(
    common.h
    events.h
    keys.h
    path.h
    query_metrics_limits.h
    registry.cpp
    resolver.cpp
    utils.h
)

PEERDIR(
    library/cpp/deprecated/atomic
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/tablet_flat
    contrib/ydb/library/actors/core
)

END()
