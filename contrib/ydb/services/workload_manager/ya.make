LIBRARY()

SRCS(
    has_full_scan_matcher.cpp
    has_path_matcher.cpp
    has_shared_reading_matcher.cpp
    has_stream_matcher.cpp
    query_classifier.cpp
)

PEERDIR(
    library/cpp/threading/atomic_shared_ptr
    contrib/ydb/core/base
    contrib/ydb/core/cms/console
    contrib/ydb/core/kqp/common
    contrib/ydb/core/kqp/query_data
    contrib/ydb/core/mind
    contrib/ydb/core/protos
    contrib/ydb/core/resource_pools
    contrib/ydb/library/aclib
    contrib/ydb/library/yql/providers/pq/common
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    actors
    common
    metadata_subscription
    service
    tables
)

RECURSE_FOR_TESTS(
    ut
)
