GTEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    buffer_warmup_ut.cpp
    client_credentials_authenticator_ut.cpp
    distributing_tracker_ut.cpp
    dynamic_spec_ut.cpp
    dyntable_lease_ut.cpp
    flow_core_build_info_ut.cpp
    flow_core_version_ut.cpp
    flow_view_ut.cpp
    generate_message_id_ut.cpp
    inflight_tracker_ut.cpp
    input_context_ut.cpp
    interval_ut.cpp
    job_directory_ut.cpp
    joined_state_key_client_ut.cpp
    key_builder_ut.cpp
    key_ut.cpp
    message_batch_ut.cpp
    message_batcher_ut.cpp
    message_ut.cpp
    payload_ut.cpp
    persisted_state_ut.cpp
    registry_ut.cpp
    resource_instance_manager_ut.cpp
    resource_manager_ut.cpp
    resource_queue_statistics_ut.cpp
    schema_ut.cpp
    select_literals_ut.cpp
    spec_ut.cpp
    state_ut.cpp
    state_cache_ut.cpp
    stream_buffer_duration_ut.cpp
    stream_inflight_limits_ut.cpp
    stream_spec_storage_ut.cpp
    timestamp_filter_ut.cpp
    time_provider_ut.cpp
    timestamp_statistics_ut.cpp
    timer_page_ut.cpp
    traverse_ut.cpp
    visit_ut.cpp
    watermark_history_ut.cpp
    yson_message_ut.cpp
    yt_connector_ut.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/common
    yt/yt/client/unittests/mock
    yt/yt/flow/library/cpp/common/unittests/mock
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/library/profiling/solomon
    yt/yt/library/query/base
    yt/yt/library/query/engine
)

SIZE(MEDIUM)

END()

RECURSE(
    binary_checksum_override
    mock
    output_collector
)
