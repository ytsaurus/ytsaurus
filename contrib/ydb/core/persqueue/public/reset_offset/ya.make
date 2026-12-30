LIBRARY()

SRCS(
    reset_offset.cpp
)

PEERDIR(
    library/cpp/containers/absl
    contrib/ydb/core/base
    contrib/ydb/core/persqueue/common
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/persqueue/public
    contrib/ydb/core/persqueue/public/describer
    contrib/ydb/core/util
    contrib/ydb/library/actors/core
    contrib/ydb/library/aclib
    contrib/ydb/library/persqueue/topic_parser
    contrib/ydb/public/api/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
