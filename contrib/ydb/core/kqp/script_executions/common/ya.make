LIBRARY()

SRCS(
    kqp_script_execution_compression.cpp
    kqp_script_execution_retries.cpp
    kqp_script_executions.cpp
)

PEERDIR(
    library/cpp/blockcodecs
    library/cpp/json/writer
    library/cpp/protobuf/interop
    library/cpp/protobuf/json
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/tx/datashard
    contrib/ydb/library/aclib
    contrib/ydb/library/yverify_stream
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/library/operation_id
    contrib/ydb/public/sdk/cpp/src/library/operation_id/protos
    yql/essentials/public/issue
)

YQL_LAST_ABI_VERSION()

END()
