#pragma once

#include <yt/yt/flow/library/cpp/common/computation_controller.h>
#include <yt/yt/flow/library/cpp/common/sink_controller.h>
#include <yt/yt/flow/library/cpp/common/source_controller.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

template <class TInterface>
class TControllerMockBase
    : public TInterface
{
public:
    const TCancelableContextPtr& GetCancelableContext() const final;

    void Init(IInitContextPtr context) override;
    void Sync() override;
    void Commit() override;
    void UpdatePartitionStatuses(const typename TInterface::TPartitionStatuses& statuses) override;

private:
    const TCancelableContextPtr CancelableContext_ = New<TCancelableContext>();
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
