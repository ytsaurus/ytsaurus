YQL_LIBRARY()

SRC(yql_yt_dq_task_preprocessor.cpp)

PEERDIR(
    library/cpp/yson
    library/cpp/yson/node
    yql/essentials/minikql
    yql/essentials/minikql/computation
    yql/essentials/providers/common/codec
    yql/essentials/utils
    yql/essentials/utils/failure_injector
    yql/essentials/utils/log
    yt/cpp/mapreduce/common
    yt/cpp/mapreduce/interface
    yt/cpp/mapreduce/interface/raw_io_interface
    yt/yql/providers/dq/interface
    yt/yql/providers/yt/codec
    yt/yql/providers/yt/codec/format
    yt/yql/providers/yt/gateway/lib
    yt/yql/providers/yt/lib/yson_helpers
    yt/yql/providers/yt/lib/yt_rpc_helpers
    yt/yql/providers/yt/provider
)

END()
