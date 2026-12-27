LIBRARY()

SRCS(
    events.cpp
    lock_handle.cpp
    snapshot_handle.cpp
    snapshot_registry.cpp
    types.cpp
)

PEERDIR(
    library/cpp/cgiparam
    library/cpp/lwtrace
    library/cpp/uri
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/scheme
    contrib/ydb/core/util
    yql/essentials/public/issue
)

END()

RECURSE_FOR_TESTS(
    ut
)
