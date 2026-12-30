LIBRARY()

SRCS(
    structured_token_credentials.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/library/yql/providers/common/token_accessor/client
    contrib/ydb/public/sdk/cpp/src/client/iam
    contrib/ydb/public/sdk/cpp/src/client/iam_private
    yql/essentials/providers/common/structured_token
)

END()
