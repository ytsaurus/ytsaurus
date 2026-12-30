INCLUDE(${ARCADIA_ROOT}/yt/yt/python/pycxx.inc)

PY_ANY_MODULE(_flow_companion_test_client PREFIX "")

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

CXXFLAGS(
    ${PYCXX_FLAGS}
)

PEERDIR(
    yt/yt/flow/library/python/companion/test_client/lib
)

EXPORTS_SCRIPT(native.exports)
PYTHON3_MODULE()

END()
