INCLUDE(${ARCADIA_ROOT}/yt/yt/python/pycxx.inc)

PY23_NATIVE_LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

CXXFLAGS(
    ${PYCXX_FLAGS}
)

SRCS(
    batch.cpp
    GLOBAL module.cpp
    row.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/companion/server
    yt/yt/python/common
)

IF (USE_ARCADIA_PYTHON)
    PY_REGISTER(_flow_companion_native)
ENDIF()

END()
