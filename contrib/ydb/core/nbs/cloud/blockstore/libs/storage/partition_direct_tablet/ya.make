LIBRARY()

SRCS(
    bsc_proxy.cpp
    delete_partition.cpp
    load_actor_adapter.cpp
    part_add_host_to_dbg.cpp
    part_remove_host_from_dbg.cpp
    part_database.cpp
    part_initschema.cpp
    part_loadstate.cpp
    part_monitoring.cpp
    part_persist_host_health.cpp
    part_storepartitionids.cpp
    part_storevolumeconfig.cpp
    part_setvchunktouched.cpp
    part_updatevchunkstate.cpp
    partition_cleanup_actor.cpp
    partition_direct.cpp
    partition_direct_actor.cpp
    partition_stub_actor.cpp
)

PEERDIR(
    contrib/ydb/core/nbs/cloud/blockstore/bootstrap
    contrib/ydb/core/nbs/cloud/blockstore/config/protos
    contrib/ydb/core/nbs/cloud/blockstore/libs/diagnostics
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/api
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/core
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/model/nbs1_compat
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/session
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/mon_page
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/protos
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct_tablet/model
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/storage_transport
    contrib/ydb/core/nbs/cloud/storage/core/libs/coroutine
    contrib/ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api

    contrib/ydb/core/protos
    contrib/ydb/library/services

    contrib/ydb/core/mind/bscontroller

    library/cpp/cgiparam
)

END()

RECURSE_FOR_TESTS(
    partition_ut
)
