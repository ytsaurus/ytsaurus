GTEST(cpp-integration-test-native-api)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    test_native_api.cpp
    write_hunks_test.cpp
)
INCLUDE(${ARCADIA_ROOT}/yt/yt/tests/cpp/test_api/common/common_tests.make.inc)

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

PEERDIR(
    yt/yt/library/query/engine
    yt/yt/tests/cpp/test_base
    yt/yt/ytlib
    yt/yt/core/test_framework
    yt/yt/library/named_value
    yt/yt/library/signature/components
)

INCLUDE(${ARCADIA_ROOT}/yt/yt/tests/recipe/recipe.inc)

TAG(
    ya:yt
    ya:fat
    ya:huge_logs
    ya:large_tests_on_single_slots
    ya:strip_global_resources
)

SIZE(LARGE)

INCLUDE(${ARCADIA_ROOT}/yt/yt/tests/integration/yt_spec.inc)

IF (SANITIZER_TYPE)
    REQUIREMENTS(ram:20)
ELSE()
    REQUIREMENTS(ram:10)
ENDIF()

END()
