LIBRARY()

SRCS(
    move.cpp
)

PEERDIR(
    contrib/ydb/library/actors/core
    contrib/ydb/core/tx/columnshard/engines/storage/actualizer/abstract
    contrib/ydb/core/tx/columnshard/engines/storage/actualizer/common
    contrib/ydb/core/tx/columnshard/engines/changes/abstract
    contrib/ydb/core/tx/columnshard/engines/changes/actualization/construction
    contrib/ydb/core/tx/columnshard/engines/scheme/versions
)

END()
