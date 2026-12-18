LIBRARY()

SRCS(
    catch_up.cpp
    mediator_time.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/tablet
    contrib/ydb/core/tx/time_cast
    contrib/ydb/library/actors/core
)

END()

RECURSE_FOR_TESTS(
    ut
)
