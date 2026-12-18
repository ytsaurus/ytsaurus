LIBRARY()

SRCS(
    blobstorage_proxy_config.h
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/groupinfo
    contrib/ydb/core/blobstorage/storagepoolmon
    contrib/ydb/library/actors/core
)

END()
