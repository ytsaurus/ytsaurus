PY3TEST()

SIZE(SMALL)

PEERDIR(
    yt/yt/tools/capacity_planner/defragmentation
)

TEST_SRCS(
    test_metrics.py
    test_placement.py
    test_reporting.py
    test_solver.py
)

END()
