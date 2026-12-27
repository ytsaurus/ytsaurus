LIBRARY()

SRCS(
    index_check.h
)

PEERDIR(
    contrib/ydb/library/accessor
)

GENERATE_ENUM_SERIALIZATION(index_check.h)

END()
