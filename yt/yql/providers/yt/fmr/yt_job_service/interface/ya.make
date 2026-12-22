YQL_LIBRARY()

SRCS(
    yql_yt_job_service.cpp
)

PEERDIR(
    yt/cpp/mapreduce/interface
    yt/cpp/mapreduce/interface/raw_io_interface
    yt/yql/providers/yt/fmr/request_options
)

END()
