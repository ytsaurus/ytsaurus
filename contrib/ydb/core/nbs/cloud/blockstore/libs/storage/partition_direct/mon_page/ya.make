YQL_LIBRARY()

SRCS(
    mon_render_chaos.cpp
    mon_render_dbg.cpp
    mon_render_local_db.cpp
    mon_render_memory.cpp
    mon_render_overview.cpp
    mon_render.cpp
    mon_util.cpp
)

PEERDIR(
    contrib/ydb/core/nbs/cloud/blockstore/libs/common/memory
    contrib/ydb/core/nbs/cloud/blockstore/libs/diagnostics
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model
    contrib/ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/mon_page/resources
    contrib/ydb/core/nbs/cloud/storage/core/libs/common

    contrib/ydb/core/base/services
    contrib/ydb/core/mind/bscontroller

    library/cpp/html/pcdata
    library/cpp/monlib/service/pages
    library/cpp/resource
    library/cpp/string_utils/quote
)

END()

RECURSE_FOR_TESTS(
    ut
)
