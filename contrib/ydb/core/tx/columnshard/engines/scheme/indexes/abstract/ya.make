YQL_LIBRARY()

SRCS(
    constructor.cpp
    collection.cpp
    header.cpp
    abstract.cpp
    meta.cpp
    checker.cpp
    common.cpp
)

PEERDIR(
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/formats/arrow/accessor/sub_columns
    contrib/ydb/core/formats/arrow/program/index_check
    contrib/ydb/core/tx/columnshard/engines/protos  # stopgap: proper edge (-> skip_index/portions) cycles
    contrib/ydb/library/formats/arrow/protos
    yql/essentials/core/arrow_kernels/request
)

GENERATE_ENUM_SERIALIZATION(common.h)

END()
