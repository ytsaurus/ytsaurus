PY3TEST()

NO_CHECK_IMPORTS()

TEST_SRCS(
    test_protocol.py
)

PEERDIR(
    yt/yt/flow/library/python/companion
    yt/yt/flow/library/python/companion/test_client
    library/python/port_manager
)

DEPENDS(
    yt/yt/flow/library/python/companion/cpp_tests/binary
)

SIZE(MEDIUM)

TIMEOUT(180)

END()

RECURSE(
    binary
)
