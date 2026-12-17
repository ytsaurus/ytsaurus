LIBRARY()
INCLUDE(${ARCADIA_ROOT}/contrib/ydb/public/sdk/cpp/sdk_common_arcadia.inc)

SRCS(
    pull_client.cpp
    pull_connector.cpp
)

PEERDIR(
    library/cpp/monlib/encode/json
    library/cpp/monlib/metrics
    library/cpp/monlib/service
    library/cpp/monlib/service/pages
    contrib/ydb/public/sdk/cpp/src/client/extension_common
)

END()
