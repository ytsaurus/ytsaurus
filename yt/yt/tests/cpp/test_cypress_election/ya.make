GTEST(cpp-integration-test-cypress-election)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    test_cypress_election.cpp
)

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

PEERDIR(
    yt/yt/library/cypress_election
    yt/yt/library/query/engine
    yt/yt/core/test_framework
    yt/yt/tests/cpp/test_base
    yt/yt/ytlib
)

TAG(ya:huge_logs)

# remove after YT-19477
IF (OPENSOURCE)
    TAG(ya:not_autocheck)
ENDIF()

IF (YT_TEAMCITY)
    TAG(ya:yt ya:fat ya:strip_global_resources)

    YT_SPEC(yt/yt/tests/integration/spec_teamcity.yson)

    SIZE(LARGE)
ELSE()
    SIZE(MEDIUM)
ENDIF()

INCLUDE(${ARCADIA_ROOT}/yt/yt/tests/recipe/recipe.inc)

IF (SANITIZER_TYPE)
    REQUIREMENTS(ram:16)
ENDIF()

END()
