PY3TEST()

NO_BUILD_IF(SANITIZER_TYPE)

PY_SRCS(
    common.py
)

TEST_SRCS(
    conftest.py
    test_qtworker.py
    test_simple.py
    test_udfs.py
    test_ytflow.py
)

INCLUDE(${ARCADIA_ROOT}/yt/yt/tests/integration/YaMakeBoilerplateForTests.txt)
YT_SPEC(yt/yql/tests/agent/spec_non_root.yson)

DEPENDS(
    yt/yt/packages/tests_package
    yt/yql/agent/bin
    yt/yql/tests/agent/throwing_udf
    yt/yql/tools/mrjob/impl
    yt/yql/tools/qtworker
    yt/yql/tools/ytflow_worker
    yql/essentials/tools/udf_resolver/impl
    yql/essentials/tools/udf_dep_stub
    yql/essentials/udfs/common/datetime2
    yql/essentials/udfs/common/re2
    yql/essentials/udfs/common/file
    yql/essentials/udfs/common/python/python3_small
    yql/essentials/udfs/common/streaming
    yql/essentials/udfs/common/string
    yql/essentials/udfs/common/yson2
    yql/essentials/udfs/test/simple
)

PEERDIR(
    contrib/python/dirty-equals
    library/python/port_manager
    yql/essentials/providers/common/proto
    yt/yt/tests/conftest_lib
    yt/python/yt/environment/components/yql_agent
    yt/yql/tests/common/test_framework
)

DATA(
    arcadia/yql/essentials/data/language/langver.json
    arcadia/yt/yql/cfg/tests/gateways.conf
)

IF (NOT OPENSOURCE)
    INCLUDE(ya_non_opensource.inc)
ENDIF()

IF (SANITIZER_TYPE)
    DEPENDS(
        contrib/libs/llvm18/tools/llvm-symbolizer
    )
    REQUIREMENTS(ram:60)
ELSE()
    REQUIREMENTS(ram:32)
ENDIF()

FORK_TESTS(MODULO)
SPLIT_FACTOR(16)

ENV(YT_LOCAL=1)
ENV(YQL_AGENT_ENVIRONMENT=tests)

# Undo YT_DISABLE_MULTIDAEMON=true set by YaMakeBoilerplateForTests.txt so this suite can run the
# cluster as a single multidaemon process (TestQueriesYqlBase sets ENABLE_MULTIDAEMON = True).
# An empty value reads as falsy in yt_env_setup, unlike "false".
ENV(YT_DISABLE_MULTIDAEMON=)

TAG(ya:huge_logs)

END()
