REQUIREMENTS(ram_disk:4)

DEFAULT(YT_CONFIG_PATCH {scheduler_count=1;jobs_user_slot_count=3;queue_agent_state_target_version=7;})

SET(YT_DB_MODE chaos)
DEFAULT(YT_TABLET_CELL_BUNDLE_NAME test-chaos)

IF (OS_LINUX AND NOT OPENSOURCE)
    DEFAULT(PREBUILT_YT_PACKAGE_DIR yt/packages/ytflow_latest)
ENDIF()

INCLUDE(${ARCADIA_ROOT}/yt/recipe/chaos/recipe.inc)
