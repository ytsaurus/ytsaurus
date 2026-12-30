YQL_LIBRARY()

SRCS(
    events.cpp
)

GENERATE_ENUM_SERIALIZATION(events.h)

GENERATE_ENUM_SERIALIZATION(event_ids.h)

PEERDIR(
    library/cpp/threading/future
    contrib/ydb/core/fq/libs/graph_params/proto
    contrib/ydb/core/fq/libs/protos
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/providers/common/db_id_async_resolver
    contrib/ydb/library/yql/providers/dq/provider
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/client/types/status
    yql/essentials/core
    yql/essentials/public/issue
)

END()
