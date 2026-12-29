LIBRARY()

SRCS(
    GLOBAL wrapper.cpp
    settings.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    library/cpp/json
    library/cpp/protobuf/json
    contrib/ydb/core/base
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/protos
    contrib/ydb/core/tx/columnshard/blobs_action/abstract
    contrib/ydb/core/tx/columnshard/common
    contrib/ydb/core/tx/columnshard/engines/changes/abstract
    contrib/ydb/core/tx/columnshard/engines/portions
    contrib/ydb/core/tx/columnshard/engines/scheme
    contrib/ydb/core/tx/columnshard/engines/storage/optimizer/abstract
    contrib/ydb/core/tx/columnshard/engines/storage/optimizer/lbuckets/planner
    contrib/ydb/core/tx/columnshard/engines/storage/optimizer/tiling
    contrib/ydb/library/conclusion
    contrib/ydb/library/intersection_tree
)

END()
