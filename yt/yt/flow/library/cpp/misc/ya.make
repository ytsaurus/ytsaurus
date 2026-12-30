LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    backtrace_ypath_service.cpp
    compact_unversioned_owning_row.cpp
    counter.cpp
    decayed_sum.cpp
    debug_build_warning.cpp
    destruction_context.cpp
    deploy_info.cpp
    deploy_url_provider.cpp
    hash_range_throttler.cpp
    identifier.cpp
    crash_recorder.cpp
    cpu_accounting.cpp
    GLOBAL error_backtrace_enricher.cpp
    indexed_yson_string.cpp
    lexicographically_serialize.cpp
    linear_system.cpp
    load_throughput_throttler.cpp
    mutable_unversioned_row.cpp
    node_address_provider.cpp
    node_info.cpp
    ordered_memory.cpp
    read_plan.cpp
    reconfigurable.cpp
    retryable_client_spec.cpp
    retryable_client.cpp
    retryable_transaction.cpp
    self_signed_certificate.cpp
    weighted_random.cpp
)

PEERDIR(
    contrib/libs/eigen
    contrib/libs/openssl
    contrib/libs/pdqsort
    library/cpp/build_info
    library/cpp/int128
    library/cpp/yt/error
    library/cpp/yt/memory
    library/cpp/yt/misc
    yt/yt/client
    yt/yt/core
    yt/yt/flow/library/cpp/misc/proto
    yt/yt/flow/library/cpp/client
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/library/backtrace_introspector
)

END()

RECURSE(
    proto
    testing
)

RECURSE_FOR_TESTS(
    unittests
)

IF (NOT SANITIZER_TYPE)
    RECURSE_FOR_TESTS(
        benchmarks
    )
ENDIF()

IF (OPENSOURCE_PROJECT != "yt-cpp-sdk")
    RECURSE_FOR_TESTS(
        fuzz
    )
ENDIF()
