PY3TEST()

SET(YT_SIZE_BUNDLED_TESTS yes)

INCLUDE(../../YaMakeBoilerplateForTestsWithConftest.txt)

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

DEPENDS(
    yt/yt/tests/integration/test_plugin_server
)

PEERDIR(
    yt/yt/tests/integration/misc
)

END()
