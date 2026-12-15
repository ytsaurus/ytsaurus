#pragma once

#ifndef HELPERS_INL_H_
    #error "Direct inclusion of this file is not allowed, include helpers.h"
    // For the sake of sane code completion.
    #include "helpers.h"
#endif

#include <yt/yt/core/concurrency/scheduler_api.h>

namespace NYT::NFlow::NTables::NTesting {

////////////////////////////////////////////////////////////////////////////////

template <class TAction>
void CommitTabletTransaction(const NApi::IClientPtr& client, TAction&& action)
{
    auto tx = NConcurrency::WaitFor(client->StartTransaction(NTransactionClient::ETransactionType::Tablet))
        .ValueOrThrow();
    action(tx);
    NConcurrency::WaitFor(tx->Commit())
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables::NTesting
