LIBRARY()

SRCS(
    ../nbs_dbg_like_alloc_helper.cpp
    ../nbs_dbg_like_alloc_helper.h
    ../nbs_dbg_like_load.cpp
    ../nbs_dbg_like_load.h
    ../nbs_dbg_like_load_defs.h
    ../nbs_dbg_like_load_service.cpp
    ../nbs_dbg_like_load_service.h
    ../nbs_dbg_like_load_tablet.cpp
    ../nbs_dbg_like_load_tablet.h
)

PEERDIR(
    library/cpp/containers/absl
    library/cpp/histogram/hdr
    library/cpp/http/fetch
    library/cpp/json
    library/cpp/json/writer
    library/cpp/monlib/dynamic_counters
    library/cpp/monlib/dynamic_counters/percentile
    library/cpp/monlib/service
    library/cpp/monlib/service/pages
    contrib/ydb/core/base
    contrib/ydb/core/base/services
    contrib/ydb/core/blobstorage/base
    contrib/ydb/core/blobstorage/ddisk
    contrib/ydb/core/keyvalue
    contrib/ydb/core/load_test/common
    contrib/ydb/core/mind/hive
    contrib/ydb/core/mon
    contrib/ydb/core/nbs/cloud/storage/core/protos
    contrib/ydb/core/protos
    contrib/ydb/core/scheme
    contrib/ydb/core/tablet
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/core/util
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/wilson
    contrib/ydb/library/wilson_ids
    contrib/ydb/public/lib/base
)

GENERATE_ENUM_SERIALIZATION_WITH_HEADER(../nbs_dbg_like_load_defs.h)

IF (OS_LINUX)
    SRCS(../nbs2_load_actor.cpp)

    PEERDIR(
        library/cpp/protobuf/json
        library/cpp/time_provider
        contrib/ydb/core/nbs/cloud/blockstore/libs/common
        contrib/ydb/core/nbs/cloud/blockstore/libs/service
        contrib/ydb/core/nbs/cloud/blockstore/libs/storage/api
        contrib/ydb/core/nbs/cloud/blockstore/tools/testing/loadtest/lib
        contrib/ydb/core/nbs/cloud/storage/core/libs/common
        contrib/ydb/core/nbs/cloud/storage/core/libs/diagnostics
        contrib/ydb/library/workload/abstract
        contrib/ydb/library/workload/kv
        contrib/ydb/library/workload/stock
        contrib/ydb/public/sdk/cpp/src/client/proto
        contrib/ydb/public/sdk/cpp/src/library/operation_id
    )
ENDIF()

END()
