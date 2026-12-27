PY3TEST()

TEST_SRCS(
    test_conflict_horizon.py
)

SET(YT_TABLET_CELL_BUNDLE_NAME flow-bundle)

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/tests/recipes/local_yt_chaos.inc)

PEERDIR(
    yt/python/client_with_rpc
)

REQUIREMENTS(
    cpu:4
    ram:16
)

TAG(ya:huge_logs)

SIZE(MEDIUM)

END()
