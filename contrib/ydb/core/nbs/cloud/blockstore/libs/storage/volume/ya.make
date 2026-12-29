LIBRARY()

SRCS(
    volume.cpp
    volume_actor.cpp
    volume_database.cpp
    volume_initschema.cpp
    volume_loadstate.cpp
    volume_store_partition_tablet_id.cpp
)

PEERDIR(
    contrib/ydb/core/nbs/cloud/blockstore/libs/kikimr
    contrib/ydb/core/nbs/cloud/blockstore/libs/service
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/api
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/core
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/model/nbs1_compat
    contrib/ydb/core/nbs/cloud/storage/core/libs/common
    contrib/ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api

    contrib/ydb/library/actors/core
    library/cpp/lwtrace
    library/cpp/monlib/service/pages
    library/cpp/protobuf/util

    contrib/ydb/core/base
    contrib/ydb/core/blockstore/core
    contrib/ydb/core/mind
    contrib/ydb/core/node_whiteboard
    contrib/ydb/core/scheme
    contrib/ydb/core/tablet
    contrib/ydb/core/tablet_flat
)

END()

RECURSE_FOR_TESTS(
    volume_ut
)
