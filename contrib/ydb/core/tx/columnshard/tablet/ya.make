LIBRARY()

SRCS(
    ext_tx_base.cpp
    write_queue.cpp
)

PEERDIR(
    contrib/ydb/core/tx/columnshard/hooks/abstract
    contrib/ydb/core/tx/columnshard/tracing
    library/cpp/lwtrace
)

END()
