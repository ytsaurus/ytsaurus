LIBRARY()

SRCS(subsystem.cpp)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/nodewarden
    contrib/ydb/core/blobstorage/subsystem/interface
)

END()

RECURSE(interface mock)

RECURSE_FOR_TESTS(ut)
