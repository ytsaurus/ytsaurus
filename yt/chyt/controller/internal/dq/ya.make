GO_LIBRARY()

SRCS(
    api.go
    artifacts.go
    cluster_initializer.go
    commands.go
    config.go
    controller.go
    credentials.go
    defaults.go
    discovery.go
    paths.go
    runtime.go
    speclet.go
)

GO_TEST_SRCS(
    cluster_initializer_test.go
    config_test.go
    controller_test.go
    credentials_test.go
    defaults_test.go
    options_test.go
)

END()

RECURSE_FOR_TESTS(
    gotest
)
