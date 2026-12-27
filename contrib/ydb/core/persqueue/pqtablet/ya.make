LIBRARY()

SRCS(
    fix_transaction_states.cpp
    metering_sink.cpp
    pq_impl.cpp
    pq_impl_app.cpp
    pq_impl_app_sendreadset.cpp
    transaction.cpp
)



PEERDIR(
    contrib/libs/fmt
    contrib/ydb/core/base
    contrib/ydb/core/persqueue/pqtablet/common
    contrib/ydb/core/persqueue/common/proxy
    contrib/ydb/core/persqueue/public/counters
    contrib/ydb/core/persqueue/pqtablet/batching
    contrib/ydb/core/persqueue/pqtablet/cache
    contrib/ydb/core/persqueue/pqtablet/partition
    contrib/ydb/core/persqueue/pqtablet/readproxy
)

END()

RECURSE(
    batching
    blob
    common
    partition
    quota
    readproxy
)

RECURSE_FOR_TESTS(
)
