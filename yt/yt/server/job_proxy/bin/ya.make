PROGRAM(ytserver-job-proxy)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

INCLUDE(${ARCADIA_ROOT}/yt/ya_allocator.inc)

SRCS(
    main.cpp
)

PEERDIR(
    yt/yt/server/job_proxy
)

END()
