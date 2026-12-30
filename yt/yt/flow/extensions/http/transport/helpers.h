#pragma once

#include <yt/yt/core/actions/callback.h>
#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/http/public.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

void ConfigureDirectHttpClient(NHttp::TClientConfig& config, int maxIdleConnections);

TFuture<void> ReadHttpResponseBody(
    const NHttp::IResponsePtr& response,
    const TCallback<bool(const TSharedRef&)>& consumeChunk = {});

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
