LIBRARY()
YQL_LAST_ABI_VERSION()

SRCS(
    service.cpp
    controller_client.cpp
    store_initializer.cpp
    artifact_table_initializer.cpp
    kv_body_store.cpp
    table_query.cpp
    udf_name.cpp
    wasm_compile_actor.cpp
    wasm_library_compile_actor.cpp
    wasm_artifact_load_actor.cpp
    blob_chunks.cpp
)

PEERDIR(
    library/cpp/digest/md5
    library/cpp/json
    library/cpp/monlib/dynamic_counters
    contrib/ydb/core/base
    contrib/ydb/core/keyvalue
    contrib/ydb/core/kqp/common/dynamic_function_registry
    contrib/ydb/core/protos
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/library/accessor
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    contrib/ydb/library/services
    contrib/ydb/library/sql_identifier
    contrib/ydb/library/table_creator
    contrib/ydb/public/api/protos
    contrib/ydb/public/lib/udf/manifest
    contrib/ydb/services/metadata
    contrib/ydb/services/metadata/abstract
    contrib/ydb/services/metadata/manager
    contrib/ydb/services/metadata/request
    contrib/ydb/services/udf_store/compile_controller/protos
    contrib/ydb/services/udf_store/metadata_subscription
    contrib/ydb/services/udf_store/wasm
    yql/essentials/minikql
)

END()

RECURSE(
    compile_controller
    wasm
)

RECURSE_FOR_TESTS(
    ut
    ut_orchestration
    ut_storage
)
