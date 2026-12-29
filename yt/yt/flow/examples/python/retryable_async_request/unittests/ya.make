PY3TEST()

NO_CHECK_IMPORTS()

TEST_SRCS(test_retryable_async_request.py)

PEERDIR(
    yt/yt/flow/library/python/companion/test_harness
    yt/yt/flow/examples/python/retryable_async_request
)

SIZE(SMALL)

END()
