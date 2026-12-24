#pragma once

#include "public.h"

#include <yt/yt/core/rpc/public.h>

namespace NYT::NSequoiaClient {

////////////////////////////////////////////////////////////////////////////////

//! Expiration breaks the reference cycle with the local connection. Cache hits never postpone it.
ISequoiaClientPtr CreateWeakSequoiaClient(
    ISequoiaConnectionPtr connection,
    NRpc::TAuthenticationIdentity authenticationIdentity,
    TDuration expirationTimeout);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSequoiaClient
