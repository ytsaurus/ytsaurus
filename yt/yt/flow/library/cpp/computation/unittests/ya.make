GTEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    async_processor_manager_ut.cpp
    async_processor_ut.cpp
    failed_messages_ut.cpp
    repaired_messages_ut.cpp
    read_delay_ut.cpp
    compact_output_store_ut.cpp
    key_count_observer_ut.cpp
    key_count_computation_ut.cpp
    computation_base_ut.cpp
    computation_test_harness.cpp
    computation_tracer_ut.cpp
    processing_observation_accumulator_ut.cpp
    event_timestamp_assigner_ut.cpp
    input_store_ut.cpp
    simple_external_state_joiner_ut.cpp
    simple_external_state_manager_ut.cpp
    sink_init_ut.cpp
    static_table_key_visitor_joiner_ut.cpp
    key_visitor_store_ut.cpp
    key_visitor_ut.cpp
    lineage_accumulator_ut.cpp
    message_filter_ut.cpp
    output_system_timestamp_ut.cpp
    meta_setter_ut.cpp
    registry_ut.cpp
    resource_ut.cpp
    simple_state_adapter_ut.cpp
    state_client_ut.cpp
    state_providers_ut.cpp
    swift_map_validation_ut.cpp
    swift_map_computation_ut.cpp
    swift_timer_spec_validation_ut.cpp
    paged_timer_store_differential_ut.cpp
    paged_timer_store_ut.cpp
    timer_page_catalogue_ut.cpp
    timer_page_data_ut.cpp
    timer_store_ut.cpp
    transform_ordered_source_validation_ut.cpp
    watermark_generator_ut.cpp
)

PEERDIR(
    yt/yt/client/hedging/unittests/mock
    yt/yt/client/unittests/mock
    yt/yt/core/test_framework
    yt/yt/flow/library/cpp/computation
    yt/yt/flow/library/cpp/common/unittests/mock
    yt/yt/flow/library/cpp/connectors/common
    yt/yt/flow/library/cpp/connectors/random
    yt/yt/flow/library/cpp/distributed_throttler
    yt/yt/flow/library/cpp/process_function/host
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/flow/library/cpp/tables/unittests/mock
    yt/yt/library/profiling/solomon
    yt/yt/library/query/engine
)

FORK_TESTS()

SIZE(SMALL)

END()
