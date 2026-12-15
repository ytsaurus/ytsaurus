GTEST(unittester-tablet-node)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

ALLOCATOR(TCMALLOC)

SRCS(
    proto/simple_transaction_supervisor.proto

    lookup_ut.cpp
    ordered_dynamic_store_ut.cpp
    ordered_store_manager_ut.cpp
    replication_log_ut.cpp
    simple_tablet_manager.cpp
    simple_transaction_supervisor.cpp
    sorted_chunk_store_ut.cpp
    sorted_dynamic_store_pt.cpp
    sorted_dynamic_store_ut.cpp
    sorted_store_manager_stress.cpp
    sorted_store_manager_ut.cpp
    store_context_mock.cpp
    table_puller_helpers_ut.cpp
    table_settings_ut.cpp
    tablet_cell_write_manager_ut.cpp
    tablet_context_mock.cpp
    tablet_ut.cpp
)

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

PEERDIR(
    yt/yt/library/query/row_comparer
    yt/yt/server/node
    yt/yt/server/tools
    yt/yt/server/lib/hydra/mock
)

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    TAG(
        ya:fat
    )
ELSE()
    SIZE(MEDIUM)
ENDIF()

FORK_SUBTESTS()

SPLIT_FACTOR(16)

REQUIREMENTS(ram:20)

END()
