PY3TEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/tests/recipes/local_yt.inc)

TEST_SRCS(
    test_vanilla_launcher.py
)

PEERDIR(
    yt/recipe/basic/lib
    yt/python/yt/wrapper
)

DEPENDS(
    yt/yt/flow/tests/vanilla_launcher/launcher
)

REQUIREMENTS(
    cpu:4
    ram:16
)

SIZE(MEDIUM)

END()
