RECURSE_FOR_TESTS(
    ut
)

LIBRARY()

SRCS(
    audit_denylist.cpp
    audit.cpp
    url_matcher.cpp
)

PEERDIR(
    library/cpp/cgiparam
    library/cpp/json
    library/cpp/monlib/service
    library/cpp/protobuf/json
    contrib/ydb/library/actors/http
    contrib/ydb/library/net
    contrib/ydb/core/audit
)

END()
