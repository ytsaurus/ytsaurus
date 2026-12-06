PY23_LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

IF (PYTHON2)
    PEERDIR(yt/python_py2/yt/local)
ELSE()
    PEERDIR(
        yt/python/yt/environment

        # It is necessary for possible presence of tables in YSON format in local cypress dir.
        yt/yt/python/yt_yson_bindings
    )

    PY_SRCS(
        NAMESPACE yt.local

        __init__.py
        commands.py
        helpers.py
        platform_config.py
    )
ENDIF()

END()

RECURSE_FOR_TESTS(
    tests/platform_config
)
