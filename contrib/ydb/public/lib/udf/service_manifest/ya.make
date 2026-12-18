LIBRARY()

SRCS(manifest.cpp)

PEERDIR(
    library/cpp/json
    contrib/ydb/public/lib/udf/manifest
    contrib/ydb/udfs/wasm/sdk/services
)

END()
