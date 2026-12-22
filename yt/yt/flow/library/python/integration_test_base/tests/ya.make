PY3TEST()

TEST_SRCS(
    test_external_clusters.py
    test_final_diagnostics.py
    test_internal_states.py
    test_local_clusters.py
    test_pool_defaults.py
)

PEERDIR(
    yt/yt/flow/library/python/integration_test_base
)

END()
