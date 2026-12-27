LIBRARY()

SRCS(
    consumers.cpp
    policy.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/tx/columnshard/blobs_action/counters
    contrib/ydb/core/tx/columnshard/data_accessor/abstract
    contrib/ydb/core/tx/general_cache/usage
)

END()
