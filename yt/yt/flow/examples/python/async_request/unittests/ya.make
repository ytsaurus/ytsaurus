PY3TEST()

NO_CHECK_IMPORTS()

TEST_SRCS(test_async_request.py)

PEERDIR(
    yt/yt/flow/library/python/companion/test_harness
    yt/yt/flow/examples/python/async_request
)

SIZE(SMALL)

END()
