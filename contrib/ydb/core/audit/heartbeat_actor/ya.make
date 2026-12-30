LIBRARY()

SRCS(
    heartbeat_actor.cpp
)

PEERDIR(
    contrib/ydb/core/audit
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/interconnect/address
)

END()
