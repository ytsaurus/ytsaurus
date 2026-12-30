YQL_LIBRARY()

SRCS(
    object.cpp
    update.cpp
    converter.cpp
    context.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/scheme
    contrib/ydb/core/tx/columnshard/engines/scheme/defaults/common
    contrib/ydb/library/accessor
    contrib/ydb/core/protos
    contrib/ydb/library/actors/wilson
    contrib/ydb/library/formats/arrow
    contrib/ydb/public/sdk/cpp/src/client/types/credentials
)

END()
