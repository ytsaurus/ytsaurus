LIBRARY()

SRCS(
    GLOBAL logic.cpp
    builder.cpp
    remap.cpp
    iterator.cpp
)

PEERDIR(
    library/cpp/containers/absl
    contrib/ydb/core/tx/columnshard/engines/changes/compaction/common
    contrib/ydb/core/formats/arrow/accessor/dictionary
    contrib/ydb/core/formats/arrow/accessor/sub_columns
)

END()

RECURSE_FOR_TESTS(
    ut
)
