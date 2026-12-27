GTEST(unittester-flow-controller)

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    async_balancer_ut.cpp
    chunked_modification_ut.cpp
    compact_rebalance_actions_ut.cpp
    computation_duration_metrics_ut.cpp
    config_ut.cpp
    controller_service_ut.cpp
    controller_ut.cpp
    dyntable_election_manager_ut.cpp
    flow_executor_ut.cpp
    input_messages_watermark_ut.cpp
    job_manager_ut.cpp
    lease_manager_ut.cpp
    lineage_aggregator_ut.cpp
    idle_partition_ut.cpp
    availability_groups_ut.cpp
    late_data_partitions_ut.cpp
    partitioning_ut.cpp
    resource_balancer_ut.cpp
    resource_instances_ut.cpp
    state_manager_ut.cpp
    stream_metrics_ut.cpp
    throttler_host_ut.cpp
    worker_coef_estimator_ut.cpp
    yt_connector_ut.cpp
)

PEERDIR(
    library/cpp/testing/common
    yt/yt/library/auth
    yt/yt/flow/library/cpp/common/unittests/mock
    yt/yt/flow/library/cpp/controller/unittests/mock
    yt/yt/flow/library/cpp/controller
    yt/yt/flow/library/cpp/connectors/common
    yt/yt/flow/library/cpp/connectors/random
    yt/yt/flow/library/cpp/computation
    yt/yt/flow/library/cpp/common
    yt/yt/flow/library/cpp/partitioning
    yt/yt/flow/library/cpp/process_function/host
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/library/query/engine
    yt/yt/client/unittests/mock
    yt/yt/core/test_framework
)

SIZE(MEDIUM)

END()

RECURSE_FOR_TESTS(balancer_simulation)
