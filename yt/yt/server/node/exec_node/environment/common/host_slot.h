#pragma once

#include "slot.h"

namespace NYT::NExecNode {

////////////////////////////////////////////////////////////////////////////////

class THostUserSlot
    : public TUserSlotBase
{
public:
    explicit THostUserSlot(TUserSlotContext context);

    TFuture<TVolumesPreparationResult> PrepareNonRootVolumes(
        TJobId jobId,
        const IVolumePtr& rootVolume,
        const std::vector<TBaseVolumeParamsPtr>& volumeParams,
        const std::vector<TVolumeMountPtr>& volumeMounts,
        const TJobFSSecretaryPtr& fsSecretary);
};

DEFINE_REFCOUNTED_TYPE(THostUserSlot)

////////////////////////////////////////////////////////////////////////////////

IUserSlotPtr CreateHostUserSlot(TUserSlotContext context);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
