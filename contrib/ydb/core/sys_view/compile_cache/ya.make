YQL_LIBRARY()

SRCS(
    compile_cache.h
    compile_cache.cpp
)

PEERDIR(
    library/cpp/json
    contrib/ydb/library/actors/core
    contrib/ydb/core/base
    contrib/ydb/core/kqp/runtime
    contrib/ydb/core/sys_view/common
    contrib/ydb/library/ydb_issue
)

END()
