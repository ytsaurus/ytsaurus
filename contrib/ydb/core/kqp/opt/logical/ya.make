YQL_LIBRARY()

SRCS(
    kqp_opt_log_effects.cpp
    kqp_opt_log_extract.cpp
    kqp_opt_log_fulltext_index.cpp
    kqp_opt_log_helpers.cpp
    kqp_opt_log_join.cpp
    kqp_opt_log_indexes.cpp
    kqp_opt_log_json_index.cpp
    kqp_opt_log_ranges.cpp
    kqp_opt_log_ranges_predext.cpp
    kqp_opt_log_sort.cpp
    kqp_opt_log_sqlin.cpp
    kqp_opt_log_sqlin_compact.cpp
    kqp_opt_log.cpp
    kqp_opt_cbo.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/opt/cbo
    contrib/ydb/core/kqp/opt/cbo/solver
    contrib/ydb/core/kqp/tracing
    contrib/ydb/library/json_index
    contrib/ydb/library/yql/dq/common
    contrib/ydb/library/yql/dq/opt
    contrib/ydb/library/yql/providers/dq/expr_nodes
    yql/essentials/core/extract_predicate
)

END()
