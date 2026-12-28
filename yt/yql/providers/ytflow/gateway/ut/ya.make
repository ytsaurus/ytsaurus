GTEST()

EXPLICIT_DATA()

YQL_LAST_ABI_VERSION()

PEERDIR(
    library/cpp/testing/common
    library/cpp/yt/memory

    yql/essentials/minikql/computation/llvm16
    yql/essentials/providers/common/structured_token
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy

    yt/yql/providers/ytflow/gateway
    yt/yql/providers/ytflow/job
    yt/yt/client/unittests/mock
    yt/yt/flow/library/cpp/client
    yt/yt/flow/library/cpp/common
    yt/yt/flow/library/cpp/pipeline_tables
    yt/yt/library/query/portable_engine
)

SRCS(
    yql_ytflow_pipeline_ownership_ut.cpp
    yql_ytflow_pipeline_runtime_ut.cpp
    yql_ytflow_pipeline_spec_ut.cpp
    yql_ytflow_pipeline_tables_ut.cpp
    yql_ytflow_prepare_yt_ut.cpp
    yql_ytflow_result_execution_ut.cpp
    yql_ytflow_result_gateway_ut.cpp
    yql_ytflow_result_reader_ut.cpp
    yql_ytflow_utils_ut.cpp
    yql_ytflow_worker_config_ut.cpp
)

IF (NOT OPENSOURCE)
    INCLUDE(ya_non_opensource.inc)
ENDIF()

END()
