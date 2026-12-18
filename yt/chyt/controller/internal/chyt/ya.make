GO_LIBRARY()

SRCS(
    artifacts.go
    cluster_initializer.go
    cluster_secret.go
    configs.go
    controller.go
    fancy.go
    jdbc.go
    odbc.go
    resources.go
    runtime.go
    speclet.go
)

GO_TEST_SRCS(
    cluster_secret_test.go
)

IF (NOT OPENSOURCE)
    GO_TEST_SRCS(
        controller_test.go
        resources_test.go
    )
ENDIF()

END()

RECURSE_FOR_TESTS(
    gotest
)
