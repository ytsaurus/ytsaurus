LIBRARY()

SRCS(
    job_config.cpp
)

PEERDIR(
    yt/yql/providers/dq/config
)

END()

RECURSE_FOR_TESTS(
    ut
)
