LIBRARY()

SRCS(
    actor_persqueue_client_iface.cpp
    mirror_credentials.cpp
)

PEERDIR(
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/persqueue/public
    contrib/ydb/public/sdk/cpp/src/client/topic
    contrib/ydb/public/sdk/cpp/src/client/iam
    contrib/ydb/services/scheme_secret
)

END()

