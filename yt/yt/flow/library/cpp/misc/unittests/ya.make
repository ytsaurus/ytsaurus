GTEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    counter_ut.cpp
    decayed_sum_ut.cpp
    identifier_ut.cpp
    compact_unversioned_owning_row_ut.cpp
    cow_tree_ut.cpp
    cpu_accounting_ut.cpp
    cow_tree_node_ut.cpp
    cow_tree_value_ut.cpp
    debug_build_warning_ut.cpp
    deploy_info_ut.cpp
    destruction_context_ut.cpp
    linear_system_ut.cpp
    crash_recorder_ut.cpp
    bipartite_map_ut.cpp
    ema_ut.cpp
    exponential_history_ut.cpp
    error_backtrace_enricher_ut.cpp
    hash_range_throttler_ut.cpp
    indexed_yson_string_ut.cpp
    keyed_heap_ut.cpp
    lexicographically_serialize_ut.cpp
    load_throughput_throttler_ut.cpp
    mutable_unversioned_row_ut.cpp
    ordered_memory_ut.cpp
    prefetch_ut.cpp
    reconfigurable_ut.cpp
    retryable_client_ut.cpp
    retryable_transaction_ut.cpp
    self_signed_certificate_ut.cpp
    two_level_cache_ut.cpp
    weighted_random_ut.cpp
    remedian_splitter_ut.cpp
    versioned_value_ut.cpp
)

PEERDIR(
    library/cpp/testing/common
    yt/yt/client/unittests/mock
    yt/yt/flow/library/cpp/common/unittests/mock
    yt/yt/flow/library/cpp/misc
    yt/yt/flow/library/cpp/misc/testing
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/library/profiling/solomon
)

SIZE(SMALL)

END()
