PY3TEST()

TEST_SRCS(
    test.py
)

REQUIREMENTS(cpu:1)

IF (SANITIZER_TYPE OR NOT OPENSOURCE)
    REQUIREMENTS(ram:32)
ENDIF()

IF (SANITIZER_TYPE OR WITH_VALGRIND)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/contrib/ydb/tests/large.inc)
ELSE()
    TIMEOUT(600)
    SIZE(MEDIUM)
    TAG(sb:ttl=2)
ENDIF()

FORK_TESTS()
# No FORK_SUBTESTS() to keep all modes of a SQL case in one process so they share run_file.cache.
SPLIT_FACTOR(10)

DEPENDS(
    yql/essentials/tools/astdiff
    yt/yql/tools/dqrun_light
    yt/yql/tools/ytfilerun/impl
    yql/essentials/tests/common/test_framework/udfs_deps
    yql/essentials/udfs/test/test_import
)
DATA(
    arcadia/yql/essentials/data/language/features.json
    arcadia/yql/essentials/data/language/langver.json
    arcadia/yt/yql/tests/sql/hybrid_file
    arcadia/yt/yql/tests/sql/suites
)
INCLUDE(${ARCADIA_ROOT}/yql/essentials/cfg/configs.inc)

PEERDIR(
    yt/yql/tests/sql/runners
    yql/essentials/tests/common/test_framework
    library/python/testing/swag/lib
)

NO_CHECK_IMPORTS()

END()
