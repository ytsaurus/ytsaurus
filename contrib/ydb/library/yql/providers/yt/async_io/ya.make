YQL_LIBRARY()

SRCS(
    yql_yt_message_stream_source.cpp
)

PEERDIR(
    contrib/ydb/library/yql/dq/actors/compute
    contrib/ydb/library/yql/providers/common/message_stream/async_io
    contrib/ydb/library/yql/providers/common/token_accessor/client
    contrib/ydb/library/yql/providers/yt/gateway/clients/message_stream
    contrib/ydb/library/yql/providers/yt/proto
)

END()
