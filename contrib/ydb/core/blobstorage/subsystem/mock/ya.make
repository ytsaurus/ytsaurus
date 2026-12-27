LIBRARY()

SRCS(mock.cpp)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/dsproxy/mock
    contrib/ydb/core/blobstorage/subsystem/interface
)

END()
