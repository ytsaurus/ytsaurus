LIBRARY()
INCLUDE(${ARCADIA_ROOT}/contrib/ydb/public/sdk/cpp/sdk_common_arcadia.inc)

SRCS(
    callback_context.h
    executor_impl.h
    executor_impl.cpp
    log_lazy.h
    replication.h
    retry_policy.cpp
    simple_blocking_helpers.h
    trace_lazy.h
)

PEERDIR(
    contrib/ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic

    contrib/ydb/public/sdk/cpp/src/client/types
    

    library/cpp/monlib/dynamic_counters
)

END()
