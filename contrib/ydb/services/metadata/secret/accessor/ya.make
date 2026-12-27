LIBRARY()

SRCS(
    secret_id.cpp
)

PEERDIR(
    library/cpp/digest/md5
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/library/accessor
    contrib/ydb/library/aclib
)

END()
