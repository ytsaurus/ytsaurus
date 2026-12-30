PY3TEST()

TEST_SRCS(test_flea.py)

PEERDIR(
    contrib/python/protobuf
    yt/yt/flow/library/cpp/flea_delta/unittests/proto
    yt/yt/flow/library/python/flea
)

END()
