LIBRARY()

SRCS(
    federated_query.cpp
    initializers.h
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/driver_lib/service_initializer
    contrib/ydb/core/fq/libs/config/protos
    contrib/ydb/core/fq/libs/init
    contrib/ydb/core/fq/libs/shared_resources/interface
    contrib/ydb/core/protos
    contrib/ydb/core/public_http
    contrib/ydb/library/actors/core
    contrib/ydb/library/folder_service/proto
    contrib/ydb/library/security
    contrib/ydb/library/yql/providers/pq/cm_client
    yql/essentials/minikql/computation
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
