LIBRARY()

SRCS(
    events.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/library/aclib
    contrib/ydb/public/api/protos
    yql/essentials/public/issue
)

END()
