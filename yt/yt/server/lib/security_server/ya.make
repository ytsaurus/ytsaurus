LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

PROTO_NAMESPACE(yt)

SRCS(
    access_log.cpp
    helpers.cpp
    permission_checker.cpp

    proto/security_manager.proto

    user_access_validator.cpp
    config.cpp
    detailed_master_memory.cpp
)

PEERDIR(
    yt/yt/client
    yt/yt/server/lib/misc
    yt/yt/server/lib/sequoia
)

END()
