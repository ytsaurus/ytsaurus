PY3TEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/library/python/integration_test_base/recipe.inc)

TEST_SRCS(
    state_migration/yt_sync.py
    test_all_states.py
    test_state_migration.py
    yt_sync.py
)

PEERDIR(
    contrib/python/requests
    yt/yt/flow/library/python/integration_test_base/yt_sync_preset
    yt/yt/flow/library/python/queue
)

DEPENDS(
    ${MODDIR}/../companion
    ${MODDIR}/../runner
    yt/yt/flow/bin/flow_server
)

DATA(
    arcadia/${MODDIR}/alignment_watermarks.yson
    arcadia/${MODDIR}/pipeline.yson
    arcadia/${MODDIR}/state_migration/pipeline.yson
)

REQUIREMENTS(
    cpu:4
    ram:32
    ram_disk:32
)

TAG(ya:huge_logs)

SIZE(MEDIUM)

END()
