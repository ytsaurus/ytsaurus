PY3_LIBRARY()

NO_CHECK_IMPORTS()

PEERDIR(
    yt/python/yt
    yt/python/yt/environment
    yt/python/yt/environment/arcadia_interop
    yt/python/yt/sequoia_tools
    yt/python/yt/wrapper
    yt/yt/library/tracing/py
    yt/yt/python/yt_driver_bindings
    yt/yt/python/yt_yson_bindings
    yt/yt/tests/library/smooth_movement_helper
    yt/yt_proto/yt/client
    yt/yt_proto/yt/core
    contrib/python/allure-pytest
    contrib/python/decorator
    contrib/python/flaky
    contrib/python/grpcio
    contrib/python/python-dateutil
    library/python/porto
    library/cpp/xdelta3/py_bindings
)

PY_NAMESPACE(.)

PY_SRCS(
    decimal_helpers.py
    fake_snapshot_exporter.py
    gdb_helpers.py
    native_snapshot_exporter.py
    sequoia_reconstructor.py
    yt_chaos_test_base.py
    yt_commands.py
    yt_dynamic_tables_base.py
    yt_env_setup.py
    yt_error_codes.py
    yt_fast_intermediate_medium_base.py
    yt_gpu_layers_helpers.py
    yt_gpu_scheduler_helpers.py
    yt_helpers.py
    yt_io_tracking_base.py
    yt_master_cell_addition_base.py
    yt_mock_server.py
    yt_operations_archive_helpers.py
    yt_porto_volume.py
    yt_queries.py
    yt_queue_agent_test_base.py
    yt_scheduler_helpers.py
    yt_sequoia_helpers.py
    yt_type_helpers.py
)

IF (OPENSOURCE)
    PY_SRCS(
        yt_tests_opensource_settings.py
    )
ELSE()
    PY_SRCS(
        yt_tests_settings.py
    )
ENDIF()

INCLUDE(${ARCADIA_ROOT}/yt/yt/tests/library/peerdir_policy.inc)

END()

RECURSE_FOR_TESTS(
    test
)
