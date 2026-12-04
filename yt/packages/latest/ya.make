# Use UNION instead PACKAGE to avoid artifact duplication; details in DEVTOOLSSUPPORT-15693
UNION()

ENABLE(YT_PACKAGE_SUPPORTS_DARWIN)

INCLUDE(${ARCADIA_ROOT}/yt/packages/ya.make.common)

IF (OS_DARWIN)
    MESSAGE(Prebuilt local YT is not available for macOS yet. Will build it from sources)
    ENABLE(YT_RECIPE_BUILD_FROM_SOURCE)
ENDIF()

# If you need to debug local changes, run tests with this flag set to true.
#
# E.g: ya make -DYT_RECIPE_BUILD_FROM_SOURCE=yes -r -tt yt/idm-integration/internal/app/gotest/
IF (NOT YT_RECIPE_BUILD_FROM_SOURCE)
    FROM_SANDBOX(
        FILE 13970901195
        OUT ytserver-all RENAME result/ytserver-all
        EXECUTABLE
    )

    FROM_SANDBOX(
        FILE 13970917910
        OUT yt_local RENAME result/yt_local
        EXECUTABLE
    )
ELSE()
    INCLUDE(${ARCADIA_ROOT}/yt/packages/native_recipe.inc)
ENDIF()

END()
