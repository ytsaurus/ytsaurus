RECURSE_FOR_TESTS(
    ut
)

RECURSE(
    common
    switch
    csv
    helpers
    validation
    hash    
    minikql
    modifier
    scalar
    simple_builder
    splitter
    transformer
)

LIBRARY()

PEERDIR(
    contrib/libs/apache/arrow
    contrib/ydb/library/formats/arrow/simple_builder
    contrib/ydb/library/formats/arrow/transformer
    contrib/ydb/library/formats/arrow/splitter
    contrib/ydb/library/formats/arrow/modifier
    contrib/ydb/library/formats/arrow/scalar
    contrib/ydb/library/formats/arrow/hash
    contrib/ydb/library/actors/core
    contrib/ydb/library/arrow_kernels
    yql/essentials/public/types
    yql/essentials/types/binary_json
    yql/essentials/types/dynumber
    contrib/ydb/library/services
)

IF (OS_WINDOWS)
    ADDINCL(
        contrib/ydb/library/yql/udfs/common/clickhouse/client/base
        contrib/ydb/library/arrow_clickhouse
    )
ELSE()
    PEERDIR(
        contrib/ydb/library/arrow_clickhouse
    )
    ADDINCL(
        contrib/ydb/library/arrow_clickhouse
    )
ENDIF()

CFLAGS(
    -Wno-unused-parameter
)

SRCS(
    arrow_helpers.cpp
    input_stream.h
    permutations.cpp
    replace_key.cpp
    size_calcer.cpp
    simple_arrays_cache.cpp
)

END()
