LIBRARY()

SRCS(
    validation.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/scheme
    contrib/ydb/core/scheme_types
)

END()

RECURSE_FOR_TESTS(ut)
