LIBRARY()

SRCS(
    snapshot_retention.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/tx/long_tx_service/public
)

END()

RECURSE_FOR_TESTS(
    ut
)
