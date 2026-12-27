LIBRARY()

SRCS(
    classic_volume.cpp
)

PEERDIR(
    contrib/ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos
    contrib/ydb/core/protos
)

END()
