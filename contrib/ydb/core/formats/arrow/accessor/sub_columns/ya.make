YQL_LIBRARY()

PEERDIR(
    contrib/ydb/library/conclusion/verify
    library/cpp/containers/absl
    contrib/ydb/core/formats/arrow/accessor/abstract
    contrib/ydb/core/formats/arrow/accessor/common
    contrib/ydb/core/formats/arrow/accessor/plain
    contrib/ydb/core/formats/arrow/accessor/sparsed
    contrib/ydb/core/formats/arrow/accessor/dictionary
    contrib/ydb/core/formats/arrow/accessor/composite_serial
    contrib/ydb/core/formats/arrow/serializer
    contrib/ydb/core/formats/arrow/filter
    contrib/ydb/core/formats/arrow/save_load
    contrib/ydb/core/formats/arrow/container/filterable
    contrib/ydb/library/signals
    contrib/ydb/library/formats/arrow
    contrib/ydb/library/formats/arrow/protos
    yql/essentials/minikql/jsonpath
    yql/essentials/types/binary_json
)

SRCS(
    GLOBAL constructor.cpp
    GLOBAL request.cpp
    header.cpp
    partial.cpp
    data_extractor.cpp
    json_extractors.cpp
    json_value_path.cpp
    sub_column_name.cpp
    accessor.cpp
    dense_encoding/encoding.cpp
    dense_encoding/constructors.cpp
    direct_builder.cpp
    settings.cpp
    stats.cpp
    others_storage.cpp
    columns_storage.cpp
    iterators.cpp
    signals.cpp
)

CFLAGS(
    -Wno-assume
)

END()

RECURSE(
    tools
    ut_common
)

RECURSE_FOR_TESTS(
    ut
    dense_encoding/ut
)
