YQL_LIBRARY()

SRCS(
    create_external_data_source_formatter.cpp
    create_table_formatter.cpp
    create_view_formatter.cpp
    formatters_common.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    library/cpp/json
    contrib/ydb/core/base
    contrib/ydb/core/tx/columnshard/engines/storage/indexes/helper
    contrib/ydb/core/formats/arrow/serializer
    contrib/ydb/core/protos
    contrib/ydb/core/tx/columnshard/engines/scheme/defaults/protos
    contrib/ydb/core/tx/sequenceproxy
    contrib/ydb/core/ydb_convert
    contrib/ydb/library/formats/arrow/protos
    contrib/ydb/public/api/protos
    contrib/ydb/public/lib/json_value
    contrib/ydb/public/lib/ydb_cli/dump/util
    contrib/ydb/public/sdk/cpp/src/client/types
    yql/essentials/ast
    yql/essentials/minikql
    yql/essentials/public/issue
    yql/essentials/sql/settings
    yql/essentials/sql/v1/translation
    yql/essentials/sql/v1/lexer/antlr4
    yql/essentials/sql/v1/lexer/antlr4_ansi
    yql/essentials/sql/v1/proto_parser/antlr4
    yql/essentials/sql/v1/proto_parser/antlr4_ansi
)

END()

RECURSE_FOR_TESTS(
    ut
)
