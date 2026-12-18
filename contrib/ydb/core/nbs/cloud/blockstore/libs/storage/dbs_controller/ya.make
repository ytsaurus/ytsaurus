YQL_LIBRARY()

SRCS(
    dbs_controller.cpp
    dbs_controller_actor.cpp
    dbs_controller_database.cpp
    dbs_controller_permission.cpp
    dbs_controller_query.cpp
    dbs_controller_update_ddisk_map.cpp
    dbs_initschema.cpp
    dbs_loadstate.cpp
)

PEERDIR(
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/core
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/dbs_controller/protos
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/core/tablet_flat
    contrib/ydb/library/actors/core
    contrib/ydb/library/services
)

END()

RECURSE_FOR_TESTS(
    ut
)
