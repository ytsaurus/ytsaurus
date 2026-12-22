#include "transaction_rotator.h"

#include "transaction.h"
#include "transaction_manager.h"

#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/lib/hydra/hydra_context.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NTransactionServer {

using namespace NCellMaster;
using namespace NYTree;

using NHydra::HasHydraContext;

////////////////////////////////////////////////////////////////////////////////

TTransactionRotator::TTransactionRotator(
    TBootstrap* bootstrap,
    std::string transactionTitle)
    : Bootstrap_(bootstrap)
    , TransactionTitle_(std::move(transactionTitle))
{
    YT_VERIFY(Bootstrap_);
}

void TTransactionRotator::Clear()
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    PreviousTransaction_.ResetOnClear();
    Transaction_.ResetOnClear();
}

void TTransactionRotator::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Transaction_);
    PHOENIX_REGISTER_FIELD(2, PreviousTransaction_);
}

void TTransactionRotator::Rotate()
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
    YT_VERIFY(HasHydraContext());

    const auto& transactionManager = Bootstrap_->GetTransactionManager();

    // NB: Transaction commit can lead to OnTransactionFinished(), so we have
    // to ensure that OnTransactionFinished() does not return |true| for
    // this committed transaction.
    auto previousTransaction = std::exchange(PreviousTransaction_, {});
    if (IsObjectAlive(previousTransaction.Get())) {
        transactionManager->CommitMasterTransaction(
            previousTransaction.Get(),
            /*commitOptions*/ {});
    }

    PreviousTransaction_ = std::move(Transaction_);

    Transaction_.Assign(transactionManager->StartSystemTransaction(
        /*replicatedToCellTags*/ {},
        /*timeout*/ std::nullopt,
        TransactionTitle_,
        EmptyAttributes()));
}

TTransactionId TTransactionRotator::TransactionIdFromPtr(const TTransactionWeakPtr& ptr)
{
    return IsObjectAlive(ptr) ? ptr->GetId() : NullTransactionId;
}

TTransactionId TTransactionRotator::GetTransactionId() const
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    return TransactionIdFromPtr(Transaction_);
}

TTransaction* TTransactionRotator::GetTransaction() const
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    return Transaction_.Get();
}

TTransactionId TTransactionRotator::GetPreviousTransactionId() const
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    return TransactionIdFromPtr(PreviousTransaction_);
}

bool TTransactionRotator::OnTransactionFinished(TTransaction* transaction)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    if (PreviousTransaction_.Get() != transaction &&
        Transaction_.Get() != transaction)
    {
        return false;
    }

    if (Transaction_.Get() == transaction) {
        Transaction_.Reset();
    } else {
        PreviousTransaction_.Reset();
    }

    return true;
}

PHOENIX_DEFINE_TYPE(TTransactionRotator);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TTransactionRotator);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTransactionServer
