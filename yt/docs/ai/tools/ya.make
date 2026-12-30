PY3TEST()

PY_SRCS(
    yql_docs_validation_executor.py
)

TEST_SRCS(
    test_yql_docs_validation_executor.py
)

SIZE(SMALL)

END()

RECURSE(
    release_notes
    yql_sync_v2
)
