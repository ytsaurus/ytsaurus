PROTO_LIBRARY()
PROTOC_FATAL_WARNINGS()

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/public/api/protos
)

SRCS(
    checksum.proto
    schema_barrier.proto
)

END()
