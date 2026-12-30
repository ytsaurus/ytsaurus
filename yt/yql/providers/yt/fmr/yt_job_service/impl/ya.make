YQL_LIBRARY()

SRCS(
    yql_yt_job_service_impl.cpp
    yql_yt_table_write_distributed_session.cpp
)

PEERDIR(
    yt/cpp/mapreduce/interface/raw_io_interface
    library/cpp/yt/error
    yt/cpp/mapreduce/client
    yt/cpp/mapreduce/common
    yt/yql/providers/yt/fmr/utils
    yt/yql/providers/yt/fmr/yt_job_service/interface
    yql/essentials/utils
    yql/essentials/utils/log
)

END()
