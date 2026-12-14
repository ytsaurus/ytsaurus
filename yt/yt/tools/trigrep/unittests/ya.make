PY3TEST()

TEST_SRCS(
    test_cli.py
)

DEPENDS(
    yt/yt/tools/trigrep/bin
)

SIZE(SMALL)

END()
