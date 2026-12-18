LIBRARY()

SRCS(
    worker.cpp
    service.cpp
)

PEERDIR(
    contrib/ydb/core/kqp/predictor
    contrib/ydb/core/protos
    contrib/ydb/core/tx/conveyor/tracing
    contrib/ydb/core/tx/conveyor/usage
)

END()
