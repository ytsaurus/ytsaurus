YQL_LIBRARY()

SRCS(
    dq_pq_control_plane_actor.cpp
    dq_pq_info_aggregation_actor.cpp
    dq_pq_meta_extractor.cpp
    dq_pq_rd_read_actor.cpp
    dq_pq_read_actor.cpp
    dq_pq_read_actor_base.cpp
    dq_pq_write_actor.cpp
    probes.cpp
)

PEERDIR(
    library/cpp/containers/disjoint_interval_tree
    library/cpp/protobuf/interop
    library/cpp/retry
    contrib/ydb/core/fq/libs/graph_params/proto
    contrib/ydb/core/fq/libs/protos
    contrib/ydb/core/fq/libs/row_dispatcher/events
    contrib/ydb/library/accessor
    contrib/ydb/library/services
    contrib/ydb/library/yql/dq/actors/common
    contrib/ydb/library/yql/dq/actors/compute
    contrib/ydb/library/yql/providers/abstract
    contrib/ydb/library/yql/providers/common/message_stream/async_io
    contrib/ydb/library/yql/providers/common/token_accessor/client
    contrib/ydb/library/yql/providers/pq/common
    contrib/ydb/library/yql/providers/pq/gateway/abstract
    contrib/ydb/library/yql/providers/pq/gateway/clients/composite
    contrib/ydb/library/yql/providers/pq/gateway/clients/message_stream
    contrib/ydb/library/yql/providers/pq/proto
    contrib/ydb/library/yverify_stream
    contrib/ydb/public/sdk/cpp/adapters/issue
    contrib/ydb/public/sdk/cpp/src/client/driver
    contrib/ydb/public/sdk/cpp/src/client/federated_topic
    contrib/ydb/public/sdk/cpp/src/client/topic
    contrib/ydb/public/sdk/cpp/src/client/types/credentials
    yql/essentials/minikql/computation
    yql/essentials/public/types
    yql/essentials/utils/log
)

END()

RECURSE_FOR_TESTS(
    ut
)
