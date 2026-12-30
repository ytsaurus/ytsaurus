DEPENDS(
    yt/recipe/chaos
)

DEFAULT(PREBUILT_YT_PACKAGE_DIR yt/packages/latest)

IF (NOT YT_RECIPE_BUILD_FROM_SOURCE)
    DEPENDS(
        ${PREBUILT_YT_PACKAGE_DIR}
    )
    SET(YT_PACKAGE_DIR "${PREBUILT_YT_PACKAGE_DIR}")
ELSE()
    DEPENDS(
        yt/yt/packages/tests_package
    )
    SET(YT_PACKAGE_DIR "yt/yt/packages/tests_package")
ENDIF()

DEFAULT(YT_CONFIG_PATCH {})
DEFAULT(YT_CLUSTER_NAMES primary)
DEFAULT(YT_CLUSTER_CONFIG_PATCHES {primary={}})

DEFAULT(YT_DB_MODE "replicated")
DEFAULT(YT_TABLET_CELL_BUNDLE_NAME "")

DEFAULT(YT_REMOVE_RUNTIME_DATA no)

SET(YT_RECIPE_STOP_ARGS)
IF (YT_REMOVE_RUNTIME_DATA == yes)
    SET_APPEND(YT_RECIPE_STOP_ARGS --remove-runtime-data)
ENDIF()

USE_RECIPE(
    yt/recipe/chaos/yt_recipe
    --cluster-names ${YT_CLUSTER_NAMES}
    --cluster-config-patches ${YT_CLUSTER_CONFIG_PATCHES}
    --default-config ${YT_DEFAULT_CONFIG}
    --config-patch ${YT_CONFIG_PATCH}
    --cleanup-working-directory
    --package-dir ${YT_PACKAGE_DIR}
    --db-mode ${YT_DB_MODE}
    --tablet-cell-bundle-name '${YT_TABLET_CELL_BUNDLE_NAME}'
    ${YT_RECIPE_STOP_ARGS}
)
