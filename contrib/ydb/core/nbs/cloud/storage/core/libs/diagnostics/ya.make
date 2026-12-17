LIBRARY()

SRCS(
    histogram.cpp
    logging.cpp
)

PEERDIR(
    library/cpp/lwtrace
    library/cpp/unified_agent_client
    util
    contrib/ydb/core/protos/nbs
    contrib/ydb/library/services
)

END()
