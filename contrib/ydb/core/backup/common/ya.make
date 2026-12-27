LIBRARY()

SRCS(
    checksum.cpp
    encryption.cpp
    feature_flags.cpp
    fields_wrappers.cpp
    index_metadata.cpp
    metadata.cpp
    omit_backup.cpp
    secrets.cpp
)

PEERDIR(
    contrib/libs/openssl
    library/cpp/json
    contrib/ydb/core/backup/common/proto
    contrib/ydb/core/base
    contrib/ydb/core/util
    contrib/ydb/library/yverify_stream
    contrib/ydb/public/api/protos
)

GENERATE_ENUM_SERIALIZATION(metadata.h)

END()
