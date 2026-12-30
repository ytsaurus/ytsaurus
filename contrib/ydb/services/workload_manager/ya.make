LIBRARY()

SRCS(
    bulk_upsert_classifier.cpp
    classifier_base.cpp
    has_full_scan_matcher.cpp
    has_path_matcher.cpp
    has_shared_reading_matcher.cpp
    has_stream_matcher.cpp
    query_classifier.cpp
)

PEERDIR(
    library/cpp/threading/atomic_shared_ptr
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/query_data
    contrib/ydb/core/protos
    contrib/ydb/core/resource_pools
    contrib/ydb/core/scheme
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/providers/pq/common
    contrib/ydb/library/yql/providers/pq/proto
    contrib/ydb/public/api/protos
    yql/essentials/core/issue
    yql/essentials/public/issue
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    actors
    common
    metadata_subscription
    registry
    service
    tables
)

RECURSE_FOR_TESTS(
    ut
)
