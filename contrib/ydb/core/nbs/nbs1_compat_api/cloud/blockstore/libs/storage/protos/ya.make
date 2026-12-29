PROTO_LIBRARY()

EXCLUDE_TAGS(GO_PROTO)
EXCLUDE_TAGS(JAVA_PROTO)

SRCS(
    volume.proto
)

PEERDIR(
    contrib/ydb/core/nbs/cloud/storage/core/protos
    contrib/ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos
)

END()
