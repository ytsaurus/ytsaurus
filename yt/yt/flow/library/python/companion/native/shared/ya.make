INCLUDE(${ARCADIA_ROOT}/yt/yt/python/pycxx.inc)

PY_ANY_MODULE(_flow_companion_native PREFIX "")

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

CXXFLAGS(
    ${PYCXX_FLAGS}
)

PEERDIR(
    yt/yt/flow/library/python/companion/native/lib
)

EXPORTS_SCRIPT(native.exports)
PYTHON3_MODULE()

END()
