PROGRAM(ytserver-exec)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

INCLUDE(${ARCADIA_ROOT}/yt/ya_allocator.inc)

SRCS(
    main.cpp
)

PEERDIR(
    yt/yt/server/exec
    library/cpp/getopt
    contrib/libs/libc_compat/ubuntu_14
)

END()
