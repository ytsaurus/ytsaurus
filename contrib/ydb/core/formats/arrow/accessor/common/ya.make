LIBRARY(library-formats-arrow-accessor-common)

PEERDIR(
    contrib/ydb/library/conclusion/verify
    contrib/libs/apache/arrow
    library/cpp/json
    library/cpp/json/writer
    contrib/ydb/library/actors/core
    contrib/ydb/library/formats/arrow
    contrib/ydb/library/formats/arrow/protos
    yql/essentials/types/binary_json
)

SRCS(
    additional_data.cpp
    chunk_data.cpp
    const.cpp
    json_value_view.cpp
    types.cpp
)

END()

RECURSE_FOR_TESTS(
    ut
)
