GTEST()

SIZE(SMALL)

YQL_LAST_ABI_VERSION()

PEERDIR(
    library/cpp/yson/node

    yql/essentials/core
    yql/essentials/core/expr_nodes
    yql/essentials/core/services
    yql/essentials/core/type_ann
    yql/essentials/minikql
    yql/essentials/providers/common/config/transformer
    yql/essentials/providers/common/provider
    yql/essentials/providers/result/expr_nodes
    yql/essentials/providers/result/provider
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
    yt/yql/providers/ytflow/expr_nodes
    yt/yql/providers/ytflow/comp_nodes
    yt/yql/providers/ytflow/gateway
    yt/yql/providers/ytflow/integration/interface
    yt/yql/providers/ytflow/provider
    yt/yql/providers/yt/lib/lambda_builder
    yt/yql/providers/ytflow/lambda_builder
    yt/yql/providers/ytflow/job
    yt/yt/flow/library/cpp/computation
    yt/yt/flow/library/cpp/tables/unittests/mock
    yql/essentials/minikql/comp_nodes/llvm16
    yql/essentials/minikql/computation/llvm16
    yql/essentials/minikql/invoke_builtins/llvm16
    yql/essentials/providers/common/mkql
)

SRCS(
    yql_ytflow_configuration_ut.cpp
    yql_ytflow_datasink_exec_ut.cpp
    yql_ytflow_datasink_ut.cpp
    yql_ytflow_logical_optimize_ut.cpp
    yql_ytflow_physical_finalizing_setup.cpp
    yql_ytflow_physical_finalizing_ut.cpp
    yql_ytflow_physical_optimize_ut.cpp
    yql_ytflow_utils_ut.cpp
    yql_ytflow_session_aggregate_ut.cpp
)

END()
