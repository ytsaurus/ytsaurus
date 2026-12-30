LIBRARY()

SRCS(
    vdisk_leader_events.h
    vdisk_leader_participant.cpp
    vdisk_leader_participant.h
    vdisk_leader_peer_session.cpp
    vdisk_leader_peer_session.h
    vdisk_leader_quorum.h
    vdisk_leader_state.h
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/base
    contrib/ydb/core/blobstorage/groupinfo
    contrib/ydb/core/blobstorage/vdisk/common
    contrib/ydb/core/blobstorage/vdisk/metadata
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
)

END()

RECURSE_FOR_TESTS(
    ut
)
