LIBRARY()

SRCS(
    collector.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/sys_view/common
    contrib/ydb/core/util
    contrib/ydb/library/actors/core
)

END()
