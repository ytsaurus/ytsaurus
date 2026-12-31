GO_LIBRARY()

SRCS(
    artifacts.go
    cluster_initializer.go
    configs.go
    controller.go
    fancy.go
    jdbc.go
    odbc.go
    paths.go
    resources.go
    runtime.go
    speclet.go
)

GO_TEST_SRCS(
    paths_test.go
    controller_test.go
    resources_test.go
)

END()

IF (NOT OPENSOURCE)
    RECURSE(gotest)
ENDIF()
