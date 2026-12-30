PY3_LIBRARY()

PY_SRCS(
    __init__.py
)

PEERDIR(
    yt/yt/flow/library/python/companion/native/lib
)

END()

RECURSE(
    lib
    shared
)

RECURSE_FOR_TESTS(
    tests
)
