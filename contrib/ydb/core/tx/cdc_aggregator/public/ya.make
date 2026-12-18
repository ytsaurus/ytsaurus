LIBRARY()

SRCS(
    events.cpp
)

GENERATE_ENUM_SERIALIZATION(events.h)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/persqueue/common
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
)

END()
