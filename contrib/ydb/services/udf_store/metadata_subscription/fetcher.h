#pragma once

#include "snapshot.h"
#include "udf_module_behaviour.h"

#include <contrib/ydb/library/accessor/accessor.h>
#include <contrib/ydb/services/metadata/abstract/common.h>

namespace NKikimr::NUdfStore {

class TSnapshotsFetcher: public NMetadata::NFetcher::TSnapshotsFetcher<TSnapshot> {
    virtual std::vector<NMetadata::IClassBehaviour::TPtr> DoGetManagers() const override {
        return {
            TUdfModule::GetBehaviour(),
        };
    }
};

}   // namespace NKikimr::NUdfStore
