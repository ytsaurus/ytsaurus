PROTO_LIBRARY()
PROTOC_FATAL_WARNINGS()

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/scheme/protos
    contrib/ydb/public/api/protos
)

SRCS(
    cdc_target.proto
    checksum.proto
    schema_barrier.proto
)

END()
