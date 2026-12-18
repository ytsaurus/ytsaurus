LIBRARY()

SRCS(
    manager.cpp
    counters.cpp
    service.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/base
    contrib/ydb/core/tx/general_cache/source
    contrib/ydb/core/tx/general_cache/usage
)

END()
