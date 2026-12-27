LIBRARY()

SRCS(
    common.cpp
    scan_gate.cpp
    tx_scan.cpp
    tx_internal_scan.cpp
)

PEERDIR(
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/tx/columnshard/counters
    contrib/ydb/core/tx/columnshard/engines/reader/abstract
    contrib/ydb/core/tx/columnshard/engines/reader/actor
    contrib/ydb/core/tx/columnshard/engines/reader/common
)

END()
