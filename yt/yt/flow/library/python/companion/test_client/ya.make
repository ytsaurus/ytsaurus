PY3_LIBRARY()

PY_SRCS(
    __init__.py
)

PEERDIR(
    yt/yt/flow/library/python/companion
    yt/yt/flow/library/python/companion/test_client/lib
)

END()

RECURSE(
    lib
    shared
)
