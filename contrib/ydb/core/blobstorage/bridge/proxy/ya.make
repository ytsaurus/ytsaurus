LIBRARY()

    SRCS(
        bridge_proxy.cpp
        bridge_proxy.h
        bridge_proxy_counters.h
        defs.h
    )

    PEERDIR(
        contrib/ydb/core/blobstorage/bridge
        contrib/ydb/core/blobstorage/contracts
        contrib/ydb/core/blobstorage/dsproxy
        contrib/ydb/core/blobstorage/groupinfo
    )

END()
