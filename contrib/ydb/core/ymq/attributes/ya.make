LIBRARY()

SRCS(
    attributes_md5.cpp
    attributes.cpp
    attribute_name.cpp
)

PEERDIR(
    library/cpp/digest/md5
    contrib/ydb/core/persqueue/public
    contrib/ydb/core/protos
    contrib/ydb/public/api/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
