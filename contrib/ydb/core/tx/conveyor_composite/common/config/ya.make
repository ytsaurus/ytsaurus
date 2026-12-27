LIBRARY()

SRCS(
    config.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/tx/conveyor_composite/common
    contrib/ydb/library/accessor
    contrib/ydb/library/actors/core
    contrib/ydb/library/conclusion
)

END()
