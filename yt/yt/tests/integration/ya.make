PY3_LIBRARY()

SET(YT_TESTS_ROOT yt/yt/tests/integration)

PEERDIR(
    ${YT_TESTS_ROOT}/controller
    ${YT_TESTS_ROOT}/cypress
    ${YT_TESTS_ROOT}/dynamic_tables
    ${YT_TESTS_ROOT}/formats
    ${YT_TESTS_ROOT}/kafka
    ${YT_TESTS_ROOT}/master
    ${YT_TESTS_ROOT}/misc
    ${YT_TESTS_ROOT}/node
    ${YT_TESTS_ROOT}/proxies
    ${YT_TESTS_ROOT}/sequoia
    ${YT_TESTS_ROOT}/queues
    ${YT_TESTS_ROOT}/scheduler
    ${YT_TESTS_ROOT}/queries
)

END()

IF (NOT SANITIZER_TYPE)
    RECURSE(
        size_xl
        size_l
        size_m
        size_s
        s3
        scheduler_simulator
        fake_blackbox
        test_plugin_server
        yt_cli
        stress
    )
ENDIF()

IF (NOT OPENSOURCE)
    RECURSE(
        compat
    )
ENDIF()

IF (NOT OPENSOURCE AND AUTOCHECK AND BUILD_TYPE == "RELWITHDEBINFO" AND NOT YT_TEAMCITY)
    IF (OS_LINUX AND ARCH_X86_64 AND NOT SANITIZER_TYPE)
        RECURSE_FOR_TESTS(node/cri)
    ENDIF()
ENDIF()

IF (NOT YT_TEAMCITY AND SANITIZER_TYPE != "address")
    RECURSE(
        yt_fibers_printer
    )
ENDIF()

RECURSE_FOR_TESTS(
    prepare_scheduling_usage
    node/network_isolation
)
