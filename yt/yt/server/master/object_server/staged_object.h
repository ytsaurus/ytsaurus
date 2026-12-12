#pragma once

#include "public.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/server/master/object_server/object.h>

#include <yt/yt/server/master/security_server/public.h>

#include <yt/yt/server/master/transaction_server/public.h>

#include <library/cpp/yt/misc/property.h>

namespace NYT::NObjectServer {

////////////////////////////////////////////////////////////////////////////////

class TStagedObject
    : public NObjectServer::TObject
{
public:
    DEFINE_BYVAL_RW_PROPERTY(NTransactionServer::TTransactionRawPtr, StagingTransaction);
    DEFINE_BYREF_RW_PROPERTY(NSecurityServer::TAccountPtr, StagingAccount);

public:
    using TObject::TObject;

    void CheckInvariants(NCellMaster::TBootstrap* bootstrap) const override;

    //! Returns True if the object is the staging area of some transaction.
    bool IsStaged() const;

private:
    PHOENIX_DECLARE_TYPE(TStagedObject, 0x0da03e5f);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TStagedObject);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NObjectServer
