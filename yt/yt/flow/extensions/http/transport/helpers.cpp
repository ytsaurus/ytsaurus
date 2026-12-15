#include "helpers.h"

#include <yt/yt/core/http/config.h>
#include <yt/yt/core/http/http.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

void ConfigureDirectHttpClient(NHttp::TClientConfig& config, int maxIdleConnections)
{
    config.MaxRedirectCount = 0;
    config.MaxIdleConnections = maxIdleConnections;
    config.OmitQuestionMarkForEmptyQuery = true;
}

TFuture<void> ReadHttpResponseBody(
    const NHttp::IResponsePtr& response,
    const TCallback<bool(const TSharedRef&)>& consumeChunk)
{
    return response->Read().Apply(BIND([response, consumeChunk] (const TSharedRef& chunk) {
        if (chunk.Empty() || (consumeChunk && !consumeChunk(chunk))) {
            return OKFuture;
        }
        return ReadHttpResponseBody(response, consumeChunk);
    }));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
