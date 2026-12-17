PY3TEST()

TEST_SRCS(
    test.py
)

DEPENDS(
    contrib/ydb/core/base/ut_backtrace/helper
)

END()

RECURSE(
    helper
)
