LIBRARY()

SRCS(
    kikimr_lookup_actor.cpp
    kikimr_lookup_factories.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/base
    contrib/ydb/core/control/lib
    contrib/ydb/library/aclib/protos
    contrib/ydb/library/sql_identifier
    contrib/ydb/library/yql/dq/actors/compute
    contrib/ydb/library/yverify_stream
    contrib/ydb/public/api/protos
    yql/essentials/minikql/computation
    yql/essentials/providers/common/structured_token
    yql/essentials/public/types
)

YQL_LAST_ABI_VERSION()

END()
