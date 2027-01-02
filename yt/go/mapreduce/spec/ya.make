GO_LIBRARY()

SRCS(
    helpers.go
    operations.go
    spec.go
)

GO_TEST_SRCS(spec_test.go)

END()
