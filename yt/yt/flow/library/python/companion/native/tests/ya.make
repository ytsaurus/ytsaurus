PY3TEST()

TEST_SRCS(
    test_batch.py
    test_native.py
)

PEERDIR(
    yt/yt/flow/library/python/companion
    yt/yt/flow/library/python/companion/cpp
    yt/yt/flow/library/python/companion/native
    yt/yt/flow/library/python/companion/test_client
    library/python/port_manager
)

SIZE(SMALL)

END()
