PY3_LIBRARY()

PY_SRCS(
    __init__.py
    batch.py
)

PEERDIR(
    yt/yt/flow/library/python/companion
    yt/yt/flow/library/python/companion/native
)

END()
