LIBRARY()

SRCS(
    kqp_explain_prepared.cpp
    kqp_gateway_proxy.cpp
    kqp_host.cpp
    kqp_native_metadata.cpp
    kqp_prepare_checksum.cpp
    kqp_runner.cpp
    kqp_transform.cpp
    kqp_translate.cpp
    kqp_statement_rewrite.cpp
    kqp_table_parameters.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common
    contrib/ydb/core/kqp/common/compile_cache
    contrib/ydb/core/kqp/common/pg_policy
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/federated_query
    contrib/ydb/core/kqp/gateway/utils
    contrib/ydb/core/kqp/host/lazy_provider
    contrib/ydb/core/kqp/host/new_parser
    contrib/ydb/core/kqp/host/new_parser/rbo
    contrib/ydb/core/kqp/opt
    contrib/ydb/core/kqp/opt/cbo/solver
    contrib/ydb/core/kqp/provider
    contrib/ydb/core/kqp/query_compiler/remote_embedder
    contrib/ydb/core/kqp/query_data
    contrib/ydb/core/kqp/sql
    contrib/ydb/core/kqp/tracing
    contrib/ydb/core/local_indexes/bloom
    contrib/ydb/core/path_aliasing
    contrib/ydb/core/tablet_flat/base
    contrib/ydb/core/tx/columnshard/engines/scheme/defaults/common
    contrib/ydb/core/tx/columnshard/engines/storage/indexes/min_max/misc
    contrib/ydb/core/tx/long_tx_service/public
    contrib/ydb/library/yql/dq/opt
    contrib/ydb/library/yql/providers/common/http_gateway
    contrib/ydb/library/yql/providers/dq/helper
    contrib/ydb/library/yql/providers/generic/provider
    contrib/ydb/library/yql/providers/pq/provider
    contrib/ydb/library/yql/providers/s3/expr_nodes
    contrib/ydb/library/yql/providers/s3/provider
    contrib/ydb/library/yql/providers/ydb_external/common
    contrib/ydb/library/yql/providers/ydb_external/provider
    contrib/ydb/library/yql/providers/yt/provider
    yql/essentials/core
    yql/essentials/core/layers/impl
    yql/essentials/core/services
    yql/essentials/minikql/invoke_builtins
    yql/essentials/providers/common/arrow_resolve
    yql/essentials/providers/common/codec
    yql/essentials/providers/common/udf_resolve
    yql/essentials/providers/config
    yql/essentials/providers/result/provider
    yql/essentials/sql
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    new_parser
)

RECURSE_FOR_TESTS(ut lazy_provider/ut)
