LIBRARY()
YQL_LAST_ABI_VERSION()

SRCS(
    udf_module.cpp
    snapshot.cpp
    wasm_artifact.cpp
    storage_paths.cpp
)

GENERATE_ENUM_SERIALIZATION(udf_module.h)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/library/accessor
    contrib/ydb/services/metadata
    contrib/ydb/services/metadata/abstract
    contrib/ydb/services/metadata/manager
)

END()
