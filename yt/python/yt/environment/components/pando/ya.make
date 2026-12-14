PY3_LIBRARY()

IF (NOT OPENSOURCE)
    PY_SRCS(__init__.py)

    PEERDIR(
        yt/python/yt/environment
        yt/yt/orm/python/orm/yt_manager
        yt/yt/pando/python/local
    )
ENDIF()

END()
