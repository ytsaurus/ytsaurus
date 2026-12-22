PY3TEST()

# The trunk variant builds YT from source, which is prohibitively slow under a sanitizer build
# (everything is compiled in a single build). Skip it entirely when a sanitizer is enabled; the
# prebuilt-package variants still cover flow_execute under sanitizers.
IF (NOT SANITIZER_TYPE)
    # Build YT from source so this suite catches breakage on the YT side early — for any flow feature,
    # not a specific one (testing against trunk is how regressions are found fast).
    # This suite also exercises various pipeline interaction paths (HTTP proxy and CLI, besides the regular one).
    SET(YT_RECIPE_BUILD_FROM_SOURCE 1)
    SET(FLOW_EXECUTE_TEST_LEGACY_SPEC_RECOVERY 1)
    SET(FLOW_EXECUTE_CHECK_PIPELINE_MARKER_ERRORS 1)
    SET(YT_CLUSTER_CONFIG_PATCHES {primary={enable_tls=%true;};})

    DEPENDS(
        contrib/libs/openssl/apps
    )

    PEERDIR(
        yt/yt/python/yt_driver_rpc_bindings
    )

    INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/tests/flow_execute/ya.make.inc)

    FORK_SUBTESTS()
    SPLIT_FACTOR(2)
ENDIF()

END()
