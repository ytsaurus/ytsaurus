PROTO_LIBRARY()

EXCLUDE_TAGS(
    GO_PROTO
    JAVA_PROTO
)

SRCS(
    dbs_controller.proto
    dbs_controller_db.proto
)

PEERDIR(
    contrib/ydb/core/nbs/cloud/storage/core/protos
    contrib/ydb/core/protos
)

END()
