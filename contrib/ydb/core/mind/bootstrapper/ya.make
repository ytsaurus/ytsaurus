YQL_LIBRARY()

SRCS(
    configured_tablet_bootstrapper.cpp
    configured_tablet_bootstrapper.h
)

PEERDIR(
    contrib/libs/protobuf
    library/cpp/monlib/service/pages
    contrib/ydb/core/backup/controller
    contrib/ydb/core/base
    contrib/ydb/core/blob_depot
    contrib/ydb/core/cms
    contrib/ydb/core/cms/console
    contrib/ydb/core/control
    contrib/ydb/core/control/lib
    contrib/ydb/core/kesus/tablet
    contrib/ydb/core/keyvalue
    contrib/ydb/core/mind
    contrib/ydb/core/mind/bscontroller
    contrib/ydb/core/mind/hive
    contrib/ydb/core/mon
    contrib/ydb/core/protos
    contrib/ydb/core/statistics/aggregator
    contrib/ydb/core/sys_view/processor
    contrib/ydb/core/tablet
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/test_tablet
    contrib/ydb/core/tx/coordinator
    contrib/ydb/core/tx/datashard
    contrib/ydb/core/tx/mediator
    contrib/ydb/core/tx/replication/controller
    contrib/ydb/core/tx/schemeshard
    contrib/ydb/core/tx/sequenceshard
    contrib/ydb/core/tx/tx_allocator
    contrib/ydb/library/actors/core
)

DEFAULT(YDB_EMBEDDED_NBS_ENABLED yes)

IF (OS_LINUX AND YDB_EMBEDDED_NBS_ENABLED)
    CFLAGS(
        -DYDB_EMBEDDED_NBS_ENABLED
    )

    PEERDIR(
        contrib/ydb/core/nbs/cloud/blockstore/libs/storage/dbs_controller
    )
ENDIF()

END()
