YQL_LIBRARY()

SRCS(
    column_families.cpp
    tiers.cpp
    compression.cpp
    kesus_description.cpp
    table_settings.cpp
    table_description.cpp
    table_profiles.cpp
    topic_description.cpp
    replication_description.cpp
    external_data_source_description.cpp
    external_table_description.cpp
    ydb_convert.cpp
    tx_proxy_status.cpp
)

PEERDIR(
    contrib/libs/zstd
    contrib/ydb/core/base
    contrib/ydb/core/engine
    contrib/ydb/core/external_sources
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/formats/arrow/switch
    contrib/ydb/core/local_indexes/bloom
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/protos
    contrib/ydb/core/scheme
    contrib/ydb/core/tablet_flat/base
    contrib/ydb/core/tx/columnshard/engines/scheme/defaults/common
    contrib/ydb/core/util
    contrib/ydb/library/conclusion
    contrib/ydb/library/mkql_proto/protos
    contrib/ydb/public/api/protos
    contrib/ydb/public/lib/ydb_cli/dump/util
    yql/essentials/core
    yql/essentials/minikql/dom
    yql/essentials/providers/result/expr_nodes
    yql/essentials/public/udf
    yql/essentials/types/binary_json
    yql/essentials/types/dynumber
)

GENERATE_ENUM_SERIALIZATION(table_description.h)

END()

RECURSE_FOR_TESTS(
    ut
)
