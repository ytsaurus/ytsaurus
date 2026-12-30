PY3TEST()

SET(YT_SPLIT_FACTOR 30)

INCLUDE(${ARCADIA_ROOT}/yt/yt/tests/integration/YaMakeBoilerplateForTests.txt)

YT_SPEC(yt/yt/tests/integration/spec_job_batching.yson)

REQUIREMENTS(ram_disk:16)

IF (SANITIZER_TYPE)
    REQUIREMENTS(
        cpu:36
        ram:48
    )
ELSE()
    # A clique on top of a full (Sequoia: 4-cell + ground) cluster does not fit the
    # boilerplate default of cpu:10; cf. cpu:28 in yt/yt/tests/integration/size_l.
    REQUIREMENTS(
        cpu:28
        ram:24
    )
ENDIF()

PEERDIR(
    library/python/port_manager
    contrib/python/clickhouse-driver
    contrib/python/clickhouse-cityhash
    contrib/python/confluent-kafka
    contrib/python/protobuf
    yt/yt/tests/conftest_lib
    yt/yt/tests/library
    yt/python/yt/clickhouse
)

DEPENDS(
    yt/chyt/server/bin
    yt/chyt/trampoline
    yt/yt/server/log_tailer/bin
    yt/chyt/tests/dummy_logger
)

IF (SANITIZER_TYPE == "thread")
    # There is no llvm-symbolizer by default in job environment so we are going to bring it ourselves.
    # See yt/chyt/tests/server/base.py for setup code.
    DEPENDS(
        contrib/libs/llvm20/tools/llvm-symbolizer
    )
ENDIF()

DEPENDS(yt/yt/packages/tests_package)

DEPENDS(
    # Required for HTTPS proxy tests.
    contrib/libs/openssl/apps
)

ENV(YT_ENABLE_TRACE_LOG=1)
ENV(YT_ENABLE_TRACE_LOGGING=1)

PY_SRCS(
    base.py
    helpers.py
)

NO_CHECK_IMPORTS(base)

TEST_SRCS(
    conftest.py
    test_atomicity.py
    test_chunk_spec_cache.py
    test_clickhouse_schema.py
    test_cluster_connection.py
    test_columnar_read.py
    test_common.py
    test_composite.py
    test_ddl.py
    test_dynamic_tables.py
    test_http_proxy.py
    test_input_fetching.py
    test_join_and_in.py
    test_log_tailer.py
    test_materialized_views.py
    test_mutations.py
    test_native_authentication.py
    test_prewhere.py
    test_pull_distribution.py
    test_query_log.py
    test_query_registry.py
    test_query_tracker.py
    test_sql_udf.py
    test_table_functions.py
    test_tracing.py
    test_version_functions.py
    test_yson_functions.py
    test_yt_dictionaries.py
)

END()
