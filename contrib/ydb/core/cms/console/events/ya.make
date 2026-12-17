LIBRARY()

SRCS(
    console.cpp
    console.h
    configs_dispatcher.h
    configs_dispatcher_observer.h
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/library/yverify_stream
    contrib/ydb/public/api/protos
)

END()
