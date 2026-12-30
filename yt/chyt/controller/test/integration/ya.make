GO_TEST()

EXPLICIT_DATA()

SIZE(MEDIUM)

IF (NOT OPENSOURCE)
    INCLUDE(${ARCADIA_ROOT}/mapreduce/yt/python/recipe/recipe.inc)
ENDIF()

GO_TEST_SRCS(
    api_test.go
    chyt_authentication_test.go
    dq_test.go
    medium_access_test.go
    monitoring_test.go
    resource_access_test.go
    strawberry_test.go
)

IF (NOT OPENSOURCE)
    GO_TEST_SRCS(
        metrics_test.go
    )
ENDIF()

END()
