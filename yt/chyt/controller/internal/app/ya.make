GO_LIBRARY()

SRCS(
    app.go
    base_config.go
    config.go
    helpers.go
    init_cluster.go
    log.go
    one_shot_run.go
)

GO_TEST_SRCS(
    app_test.go
)

END()

IF (NOT OPENSOURCE)
    RECURSE(gotest)
ENDIF()
