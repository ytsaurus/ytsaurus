LIBRARY()

SRCS(
    backup_actor.cpp
    page.cpp
    writer.cpp
)

PEERDIR(
    contrib/libs/aws-sdk-cpp/aws-cpp-sdk-s3
    library/cpp/html/pcdata
    library/cpp/json
    library/cpp/protobuf/json
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/wrappers
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/protos
    contrib/ydb/library/services
)

END()
