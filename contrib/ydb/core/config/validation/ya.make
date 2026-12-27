YQL_LIBRARY()

SRCS(
    validators.h
    validators.cpp
    composite_conveyor_config_validator.cpp
    auth_config_validator.cpp
    client_certificate_authorization_validator.cpp
    column_shard_config_validator.cpp
    monitoring_config_validator.cpp
)

PEERDIR(
    contrib/ydb/core/blobstorage/base
    contrib/ydb/core/protos
    contrib/ydb/core/path_aliasing
    contrib/ydb/core/formats/arrow/serializer
    contrib/ydb/core/tx/conveyor_composite/common
    contrib/ydb/core/tx/conveyor_composite/common/config
    library/cpp/protobuf/json
    library/cpp/logger
)

END()

RECURSE_FOR_TESTS(
    ut
    auth_config_validator_ut
    column_shard_config_validator_ut
)
