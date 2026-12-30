PY3_PROGRAM(python_companion)

NO_CHECK_IMPORTS()

PY_SRCS(__main__.py)

PEERDIR(
    yt/yt/flow/library/python/companion/cpp
)

END()

RECURSE_FOR_TESTS(test)
