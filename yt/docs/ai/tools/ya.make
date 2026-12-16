PY3TEST()

PY_SRCS(
    release_notes_policy.py
    release_notes_repair.py
    release_notes_translation.py
    release_notes_watch.py
    yql_docs_validation_executor.py
)

TEST_SRCS(
    test_release_notes_translation.py
    test_release_notes_watch.py
    test_yql_docs_validation_executor.py
)

SIZE(SMALL)

END()

RECURSE(yql_sync_v2)
