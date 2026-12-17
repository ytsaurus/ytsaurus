LIBRARY()

SRCS(
    kqp_compile_actor.cpp
    kqp_compile_service.cpp
    kqp_compile_computation_pattern_service.cpp
    kqp_warmup_compile_actor.cpp
)

PEERDIR(
    library/cpp/protobuf/json
    contrib/ydb/core/actorlib_impl
    contrib/ydb/core/base
    contrib/ydb/core/cms/console/events
    contrib/ydb/core/kqp/common
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/common/warmup
    contrib/ydb/core/kqp/compile_service/helpers
    contrib/ydb/core/kqp/counters
    contrib/ydb/core/kqp/federated_query
    contrib/ydb/core/kqp/host
    contrib/ydb/core/kqp/tracing
    contrib/ydb/core/path_aliasing
    contrib/ydb/core/ydb_convert
    contrib/ydb/library/actors/interconnect
    contrib/ydb/library/query_actor
    contrib/ydb/library/security
    contrib/ydb/library/ydb_issue
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    helpers
    obfuscate
)

RECURSE_FOR_TESTS(
    obfuscate/ut
    ut
)
