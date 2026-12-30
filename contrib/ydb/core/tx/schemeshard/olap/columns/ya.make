YQL_LIBRARY()

SRCS(
    schema.cpp
    update.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/scheme_types
    contrib/ydb/core/formats/arrow/dictionary
    contrib/ydb/core/formats/arrow/serializer
    contrib/ydb/core/tx/schemeshard/olap/common
    contrib/ydb/core/tx/columnshard/engines/scheme/defaults/common
)

END()
