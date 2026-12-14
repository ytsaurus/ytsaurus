PY3TEST()

TEST_SRCS(
    test_recipe.py
)

PEERDIR(
    yt/python/client
)

INCLUDE(${ARCADIA_ROOT}/yt/recipe/basic/recipe.inc)

SIZE(MEDIUM)

TIMEOUT(300)

REQUIREMENTS(ram:32)

END()
