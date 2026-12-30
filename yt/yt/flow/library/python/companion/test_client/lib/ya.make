INCLUDE(${ARCADIA_ROOT}/yt/yt/python/pycxx.inc)

PY23_NATIVE_LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

CXXFLAGS(
    ${PYCXX_FLAGS}
)

SRCS(
    GLOBAL module.cpp
    rpc.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/companion/client
    yt/yt/python/common
)

IF (USE_ARCADIA_PYTHON)
    PY_REGISTER(_flow_companion_test_client)
ENDIF()

END()
