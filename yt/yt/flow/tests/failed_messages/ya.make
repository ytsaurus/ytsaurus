PY3TEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/library/python/integration_test_base/recipe.inc)

TEST_SRCS(test_failed_messages.py)

PEERDIR(
    yt/python/yt/cli
    yt/yt/flow/library/python/integration_test_base/yt_sync_preset
    yt/yt/flow/library/python/queue
)

DEPENDS(${MODDIR}/pipeline)

DATA(arcadia/${MODDIR}/pipeline/pipeline.yson)

REQUIREMENTS(
    cpu:4
    ram:32
)

TAG(ya:huge_logs)

# Run each of the three long test_capture variants in a separate chunk.
FORK_SUBTESTS(MODULO)
SPLIT_FACTOR(3)

SIZE(MEDIUM)

END()

RECURSE(pipeline)
