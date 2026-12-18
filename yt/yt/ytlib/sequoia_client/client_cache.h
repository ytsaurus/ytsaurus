#pragma once

#include "public.h"

#include <yt/yt/core/misc/public.h>

#include <yt/yt/core/rpc/public.h>

namespace NYT::NSequoiaClient {

////////////////////////////////////////////////////////////////////////////////

struct ISequoiaClientCache
    : public virtual TRefCounted
{
    virtual ISequoiaClientPtr Get(const NRpc::TAuthenticationIdentity& identity) = 0;
};

DEFINE_REFCOUNTED_TYPE(ISequoiaClientCache)

////////////////////////////////////////////////////////////////////////////////

ISequoiaClientCachePtr CreateSequoiaClientCache(
    TSlruCacheConfigPtr config,
    ISequoiaConnectionPtr connection);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSequoiaClient
