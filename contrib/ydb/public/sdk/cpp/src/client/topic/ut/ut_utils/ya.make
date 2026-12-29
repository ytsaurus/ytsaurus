LIBRARY()
INCLUDE(${ARCADIA_ROOT}/contrib/ydb/public/sdk/cpp/sdk_common_arcadia.inc)

SRCS(
    reader_buffer_metrics_registry.h
    reader_metrics_fixtures.h
    reader_metrics_registry.h
    topic_sdk_test_setup.cpp
    topic_sdk_test_setup.h
    txusage_fixture.cpp
    txusage_fixture.h
    writer_metrics_registry.h
)

PEERDIR(
    contrib/ydb/library/testlib/common
    contrib/ydb/public/sdk/cpp/src/client/persqueue_public
    contrib/ydb/public/sdk/cpp/src/client/driver
    contrib/ydb/public/sdk/cpp/src/client/topic
    contrib/ydb/public/sdk/cpp/src/client/query
    contrib/ydb/public/sdk/cpp/src/client/table
    contrib/ydb/public/sdk/cpp/src/library/grpc/client
    contrib/ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils
    contrib/ydb/public/sdk/cpp/tests/integration/topic/utils

    contrib/ydb/core/base
    contrib/ydb/core/persqueue/ut/common
    contrib/ydb/core/tx/schemeshard/ut_helpers

    library/cpp/testing/unittest
)

YQL_LAST_ABI_VERSION()

END()
