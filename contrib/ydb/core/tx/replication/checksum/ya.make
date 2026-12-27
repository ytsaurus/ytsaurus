LIBRARY()

SRCS(
    checksum.cpp
    publication.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/scheme
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/core/tx/tx_proxy
    contrib/ydb/library/query_actor
    contrib/ydb/library/table_digest
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/client/result
)

END()
