GO_LIBRARY()

SRCS(reader.go)

GO_TEST_SRCS(reader_test.go)

END()

RECURSE(gotest)
