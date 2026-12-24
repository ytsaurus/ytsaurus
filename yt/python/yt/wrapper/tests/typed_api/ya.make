PY3TEST()

SIZE(LARGE)

IF (AUTOCHECK OR YT_TEAMCITY)
    FORK_SUBTESTS()

    SPLIT_FACTOR(30)

    TIMEOUT(1800)
ENDIF()

INCLUDE(${ARCADIA_ROOT}/yt/yt/tests/integration/yt_spec.inc)

TAG(
    ya:fat
    ya:full_logs
    ya:noretries
    ya:yt
    ya:ytexec
    ya:force_sandbox
    ya:large_tests_on_single_slots
    ya:strip_global_resources
)

REQUIREMENTS(
    yav:YT_TOKEN=value:sec-01gg4hcd881t1nncr04nmbeg04:yt_token
    cpu:10
    ram:32
    ram_disk:4
)

# Enable to build and use fresh yt binaries
# SET(YT_RECIPE_BUILD_FROM_SOURCE yes)

DEPENDS(
    yt/packages/latest
)

PEERDIR(
    yt/python/yt/wrapper
    yt/python/yt/wrapper/testlib
    yt/python/yt/testlib
    yt/python/yt/yson
    yt/yt/python/yson/arrow
    yt/yt/python/yt_driver_bindings
    yt/yt/python/yt_yson_bindings

    contrib/python/allure-pytest
    contrib/python/flaky
    contrib/python/pyarrow
    contrib/python/pandas
)

COPY_FILE(../conftest.py conftest.py)

TEST_SRCS(
    conftest.py
    test_arrow.py
    test_typed_api.py
    test_stdout_redirect.py
    test_structured_skiff.py
    test_validation_schema.py
    test_parquet.py
    test_orc.py
)

END()
