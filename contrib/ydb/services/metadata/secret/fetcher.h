#pragma once

#include "snapshot.h"

#include <contrib/ydb/library/accessor/accessor.h>
#include <contrib/ydb/services/metadata/abstract/common.h>

namespace NKikimr::NMetadata::NSecret {

class TSnapshotsFetcher: public NFetcher::TSnapshotsFetcher<TSnapshot> {
protected:
    virtual std::vector<IClassBehaviour::TPtr> DoGetManagers() const override;

public:
};

}   // namespace NKikimr::NMetadata::NSecret
