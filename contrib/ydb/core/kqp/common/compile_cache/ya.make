LIBRARY()

PEERDIR(
    library/cpp/cache
    contrib/ydb/core/scheme
)

END()

RECURSE_FOR_TESTS(
    ut
)
