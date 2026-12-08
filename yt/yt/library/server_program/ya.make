LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    config.cpp
    server_program.cpp
)

PEERDIR(
    library/cpp/yt/mlock
    library/cpp/yt/phdr_cache

    yt/yt/core/service_discovery/yp # for YPSD singleton

    yt/yt/library/containers
    yt/yt/library/coredumper
    yt/yt/library/disk_manager
    yt/yt/library/fusion
    yt/yt/library/profiling/perf
    yt/yt/library/profiling/solomon
    yt/yt/library/program
    yt/yt/library/stockpile # for stockpile singleton
)

END()
