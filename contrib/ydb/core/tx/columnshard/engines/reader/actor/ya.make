LIBRARY()

SRCS(
    actor.cpp
)

PEERDIR(
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/tx/columnshard/engines/reader/abstract
    yql/essentials/core/issue
)

END()
