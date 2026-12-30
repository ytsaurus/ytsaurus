PY3_LIBRARY()

PY_SRCS(
    __init__.py
    _flea.pyx
)

PEERDIR(
    contrib/libs/protobuf
    contrib/python/protobuf
    yt/yt/flow/library/cpp/flea_delta
)

END()

RECURSE_FOR_TESTS(tests)
