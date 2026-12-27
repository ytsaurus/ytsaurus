LIBRARY()

SRCS(
    ../ddisk_load.cpp
    ../persistent_buffer_write.cpp
)

PEERDIR(
    library/cpp/containers/absl
    library/cpp/monlib/service/pages
    library/cpp/time_provider
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/ddisk
    contrib/ydb/core/control/lib
    contrib/ydb/core/load_test/common
)

END()
