LIBRARY()

SRCS(
    result.cpp
    status.cpp
)

PEERDIR(
    util
    contrib/ydb/library/conclusion/generic
)

END()

RECURSE(
    verify
)
