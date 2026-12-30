YQL_LIBRARY()

SRCS(
    describer.cpp
)

PEERDIR(
    library/cpp/containers/absl
    contrib/ydb/core/persqueue/common
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/persqueue/public/nameresolver
    contrib/ydb/core/util
#    ydb/core/persqueue/public
)

GENERATE_ENUM_SERIALIZATION(describer.h)

END()

RECURSE_FOR_TESTS(
    ut
)
