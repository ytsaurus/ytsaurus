PY3_PROGRAM(cpp_companion_test_binary)

NO_CHECK_IMPORTS()

PY_SRCS(
    __main__.py
)

PEERDIR(
    yt/yt/flow/library/python/companion/cpp
)

END()
