LIBRARY()

SRCS(
    interface.cpp
)

PEERDIR(
    library/cpp/json
    library/cpp/json/writer
    library/cpp/string_utils/base64
    contrib/ydb/core/base
    contrib/ydb/library/actors/core
    contrib/ydb/library/conclusion
    contrib/ydb/library/services
    contrib/ydb/services/bg_tasks/protos
)

END()
