LIBRARY()

SRCS(
    db_counters.h
    db_counters.cpp
    db_counters_codec.h
    db_counters_codec.cpp
    ext_counters.h
    ext_counters.cpp
    query_history.h
    query_interval.h
    query_interval.cpp
    sysview_service.h
    sysview_service.cpp
)

PEERDIR(
    contrib/ydb/library/actors/core
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/graph/api
    contrib/ydb/core/graph/service
    contrib/ydb/core/scheme
    contrib/ydb/library/aclib/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
