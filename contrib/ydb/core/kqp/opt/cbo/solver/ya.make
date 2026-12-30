YQL_LIBRARY()

PEERDIR(
    library/cpp/containers/stack_vector
    contrib/ydb/core/kqp/expr_nodes
    contrib/ydb/core/kqp/opt/cbo
    contrib/ydb/library/yql/dq/common
    contrib/ydb/library/yql/dq/expr_nodes
    contrib/ydb/library/yql/dq/opt/core
    contrib/ydb/library/yql/dq/proto
    contrib/ydb/library/yql/dq/type_ann
    yql/essentials/ast
    yql/essentials/core
    yql/essentials/core/dq_integration
    yql/essentials/core/expr_nodes_gen
    yql/essentials/public/decimal
)

SRCS(
    kqp_opt_cbo_latency_predictor.cpp
    kqp_opt_conflict_rules_collector.cpp
    kqp_opt_join.cpp
    kqp_opt_join_cbo_factory.cpp
    kqp_opt_join_cost_based.cpp
    kqp_opt_join_tree_node.cpp
    kqp_opt_predicate_normalize.cpp
    kqp_opt_predicate_selectivity.cpp
    kqp_opt_stat.cpp
)

END()

RECURSE_FOR_TESTS(ut)
