RECURSE(
    defragmentation
    lib
    optimization
    optimization/tests
    optimization/yql
)

IF (NOT OPENSOURCE)
    RECURSE(
        bin
        graphs
        collect_data
        reactor
    )
    RECURSE_FOR_TESTS(
        graphs/tests
    )
ENDIF()
