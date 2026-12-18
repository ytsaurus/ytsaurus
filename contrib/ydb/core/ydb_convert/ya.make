YQL_LIBRARY()

SRCS(
    column_families.cpp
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
    contrib/ydb/core/base
    contrib/ydb/core/engine
    contrib/ydb/core/formats/arrow/switch
    yql/essentials/core
    contrib/ydb/core/local_indexes/bloom
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/protos
    contrib/ydb/core/scheme
    contrib/ydb/core/util
    yql/essentials/types/binary_json
    yql/essentials/providers/result/expr_nodes
    yql/essentials/types/dynumber
    contrib/ydb/library/conclusion
    contrib/ydb/library/mkql_proto/protos
    yql/essentials/minikql/dom
    yql/essentials/public/udf
    contrib/ydb/public/api/protos
)

GENERATE_ENUM_SERIALIZATION(table_description.h)

END()

RECURSE_FOR_TESTS(
    ut
)
