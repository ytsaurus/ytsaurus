YQL_LIBRARY()

PEERDIR(
    contrib/ydb/library/conclusion/verify
    contrib/libs/apache/arrow
    contrib/ydb/core/formats/arrow/serializer
    contrib/ydb/core/scheme
    contrib/ydb/library/actors/core
    contrib/ydb/library/formats/arrow
    contrib/ydb/library/formats/arrow/minikql
    contrib/ydb/library/formats/arrow/modifier
    contrib/ydb/library/services
    yql/essentials/minikql
    yql/essentials/types/binary_json
    yql/essentials/types/dynumber
)

SRCS(
    arrow_batch_builder.cpp
    arrow_helpers.cpp
    arrow_helpers_minikql.cpp
    converter.cpp
    converter.h
    permutations.cpp
    process_columns.cpp
    size_calcer.cpp
    special_keys.cpp
)

END()

RECURSE(
    accessor
    container
    dictionary
    filter
    hash
    printer
    reader
    rows
    save_load
    splitter
    transformer
)

RECURSE_FOR_TESTS(
    ut
)
