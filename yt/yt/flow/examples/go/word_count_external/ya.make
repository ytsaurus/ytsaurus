GO_PROGRAM()

SRCS(
    main.go
    word_counter.go
)

GO_TEST_SRCS(
    word_counter_test.go
)

END()

RECURSE_FOR_TESTS(
    gotest
    test
)
