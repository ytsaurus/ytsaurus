LIBRARY(library-formats-arrow-validation)

PEERDIR(
    contrib/libs/apache/arrow
    contrib/ydb/library/actors/core
    contrib/ydb/library/conclusion/verify
)

SRCS(
    validation.cpp
)

END()
