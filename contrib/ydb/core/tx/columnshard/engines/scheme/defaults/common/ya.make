YQL_LIBRARY()

SRCS(
    scalar.cpp
)

PEERDIR(
    contrib/ydb/core/tx/columnshard/engines/scheme/defaults/protos
    contrib/libs/apache/arrow
    contrib/ydb/library/conclusion
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/scheme_types
    contrib/ydb/library/actors/core
    contrib/ydb/library/formats/arrow
    contrib/ydb/public/api/protos
    yql/essentials/types/binary_json
    yql/essentials/types/dynumber
    yql/essentials/minikql/dom
    yql/essentials/public/decimal
    yql/essentials/utils
    contrib/ydb/library/mkql_proto
)

END()
