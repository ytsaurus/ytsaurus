LIBRARY()

YQL_LAST_ABI_VERSION()

SRCS(query.cpp module_source.cpp)

PEERDIR(
    library/cpp/json
    contrib/ydb/core/fq/libs/common
    contrib/ydb/public/api/protos
    contrib/ydb/core/fq/libs/wasm_services/manifest
    contrib/ydb/core/fq/libs/config/protos
    contrib/ydb/core/fq/libs/wasm_services
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/dq/actors/compute
    contrib/ydb/library/yql/providers/function/gateway
    contrib/ydb/library/yql/providers/function/proto
)

END()
