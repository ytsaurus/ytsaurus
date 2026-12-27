YQL_LIBRARY()

SRCS(
    compile_cache.h
    compile_cache.cpp
)

PEERDIR(
    library/cpp/json
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/runtime/common
    contrib/ydb/core/sys_view/common
    contrib/ydb/core/sys_view/scan
    contrib/ydb/library/actors/core
    contrib/ydb/library/ydb_issue
)

END()
