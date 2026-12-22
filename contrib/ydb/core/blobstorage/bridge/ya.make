LIBRARY()
    SRCS(keep_check.cpp)
    PEERDIR(
        contrib/ydb/core/base
        contrib/ydb/library/actors/async
    )
END()

RECURSE(
    proxy
)
