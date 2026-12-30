PY3TEST()

TEST_SRCS(
    test_ci.py
    test_conflicts.py
    test_discover.py
    test_drafts.py
    test_labels.py
    test_pipeline.py
    test_planning.py
    test_publication.py
    test_quality.py
    test_queue_state.py
    test_topics.py
)

PEERDIR(
    library/python/testing/yatest_common
    yt/docs/ai/tools/yql_sync_v2
)

DEPENDS(yt/docs/ai/tools/yql_sync_v2/runner)
DATA(arcadia/yt/docs/ai/tools/yql_sync_v2/ci/flow.a.yaml)

SIZE(SMALL)

END()
