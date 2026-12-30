LIBRARY()

SRCS(
    classic_volume.cpp
    mount_validation.cpp
)

PEERDIR(
    contrib/ydb/core/nbs/cloud/storage/core/libs/common
    contrib/ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/protos
    contrib/ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos
    contrib/ydb/core/protos
)

END()
