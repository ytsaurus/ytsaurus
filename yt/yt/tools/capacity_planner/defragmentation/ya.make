PY3_LIBRARY()

PEERDIR(
    contrib/python/pandas
    yt/yt/tools/capacity_planner/lib
    yt/python/yt/wrapper
)

PY_SRCS(
    __init__.py
    configs.py
    pod_plans.py
    metrics/__init__.py
    validation.py
    placement/__init__.py
    placement/apply.py
    placement/greedy.py
    placement/helpers.py
    placement/ilp.py
    placement/pipeline.py
    reporting.py
    preprocessing/__init__.py
    preprocessing/filter_hosts.py
    preprocessing/filter_pods.py
    preprocessing/resource_limits.py
    migration_details.py
    model/__init__.py
    model/bundle_control.py
    model/helpers.py
    model/host.py
    model/cluster.py
)

RESOURCE_FILES(
    PREFIX capacity_planner/defragmentation/
    metrics/schema.yson
)

RESOURCE_FILES(
    PREFIX defrag_solver/
    placement/ilp_solver.py
    placement/helpers.py
    model/cluster.py
    model/bundle_control.py
    model/host.py
    model/helpers.py
)

END()

RECURSE_FOR_TESTS(
    test
)
