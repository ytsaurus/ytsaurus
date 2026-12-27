LIBRARY()

SRCS(
    timeout.cpp
    ss_dialog.cpp
)

PEERDIR(
    library/cpp/time_provider
    contrib/ydb/core/base
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/library/actors/core
    contrib/ydb/library/services
    contrib/ydb/services/metadata/abstract
    contrib/ydb/services/metadata/initializer
)

YQL_LAST_ABI_VERSION()

END()
