LIBRARY()

SRCS(
    ../interconnect_load.cpp
)

PEERDIR(
    contrib/ydb/core/load_test/common
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/interconnect
)

END()
