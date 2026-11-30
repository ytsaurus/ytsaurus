#include "disk_info_provider.h"

#include "config.h"
#include "disk_manager_proxy.h"

#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/concurrency/public.h>

namespace NYT::NDiskManager  {

using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

class TDiskInfoProvider
    : public IDiskInfoProvider
{
public:
    TDiskInfoProvider(
        IDiskManagerProxyPtr diskManagerProxy,
        TDiskInfoProviderConfigPtr config,
        TDiskScopeConfigPtr diskScope)
        : DiskManagerProxy_(std::move(diskManagerProxy))
        , Config_(std::move(config))
        , DiskScope_(std::move(diskScope))
    { }

    const THashSet<std::string>& GetConfigDiskIds() const final
    {
        return Config_->DiskIds;
    }

    bool IsDiskInScope(const TDiskInfo& diskInfo) const final
    {
        if (!DiskScope_) {
            return true;
        }

        bool hasFsLabel = false;
        for (const auto& fsLabel : diskInfo.PartitionFsLabels) {
            if (fsLabel.empty()) {
                continue;
            }
            hasFsLabel = true;
            if (DiskScope_->FsLabels.contains(fsLabel)) {
                return true;
            }
        }

        return !hasFsLabel && DiskScope_->DiskIds.contains(diskInfo.DiskId);
    }

    TFuture<std::vector<TDiskInfo>> GetYTDiskInfos() final
    {
        auto diskInfosFuture = DiskManagerProxy_->GetDiskInfos();
        auto ytDiskPathsFuture = DiskManagerProxy_->GetYTDiskDevicePaths();
        auto diskYTPrefix = Config_->YTDiskPrefix;

        // Merge two futures and filter disks placed in /yt.
        return diskInfosFuture.Apply(BIND([=] (const std::vector<TDiskInfo>& diskInfos) {
            return ytDiskPathsFuture.Apply(BIND([=] (const THashSet<std::string>& diskPaths) {
                std::vector<TDiskInfo> disks;

                for (const auto& diskInfo : diskInfos) {
                    auto isYtDisk = false;
                    for (const auto& path : diskPaths) {
                        if (path.starts_with(diskInfo.DevicePath)) {
                            isYtDisk = true;
                            break;
                        }
                    }

                    for (const auto& path : diskInfo.PartitionFsLabels) {
                        if (path.starts_with(diskYTPrefix)) {
                            isYtDisk = true;
                            break;
                        }
                    }

                    if (isYtDisk) {
                        disks.push_back(diskInfo);
                    }
                }

                return disks;
            }));
        }));
    }

    TFuture<void> UpdateDiskCache() final
    {
        return DiskManagerProxy_->UpdateDiskCache();
    }

    TFuture<void> RecoverDisk(const std::string& diskId) final
    {
        return DiskManagerProxy_->RecoverDiskById(diskId, ERecoverPolicy::RecoverAuto);
    }

    TFuture<void> FailDisk(
        const TDiskInfo& diskInfo,
        const std::string& reason) final
    {
        if (!IsDiskInScope(diskInfo)) {
            return MakeFuture<void>(TError("Disk %Qv is outside this node's disk scope", diskInfo.DiskId));
        }
        return DiskManagerProxy_->FailDiskById(diskInfo.DiskId, reason);
    }

    TFuture<bool> GetHotSwapEnabled() final
    {
        return DiskManagerProxy_->GetHotSwapEnabled();
    }

private:
    const IDiskManagerProxyPtr DiskManagerProxy_;
    const TDiskInfoProviderConfigPtr Config_;
    const TDiskScopeConfigPtr DiskScope_;
};

////////////////////////////////////////////////////////////////////////////////

void Serialize(const TDiskInfo& diskInfo, IYsonConsumer* consumer)
{
    NYT::NYTree::BuildYsonFluently(consumer)
        .BeginMap()
            .Item("disk_id").Value(diskInfo.DiskId)
            .Item("layout_id").Value(diskInfo.DiskLayoutId)
            .Item("disk_path").Value(diskInfo.DevicePath)
            .Item("device_name").Value(diskInfo.DeviceName)
            .Item("disk_model").Value(diskInfo.DiskModel)
            .Item("capacity").Value(diskInfo.Capacity)
            .Item("state").Value(diskInfo.State)
            .Item("class").Value(diskInfo.StorageClass)
            .Item("configured").Value(diskInfo.Configured)
            .Item("ready").Value(diskInfo.Ready)
            .Item("absent").Value(diskInfo.Absent)
            .Item("error").Value(diskInfo.Error)
        .EndMap();
}

////////////////////////////////////////////////////////////////////////////////

IDiskInfoProviderPtr CreateDiskInfoProvider(
    IDiskManagerProxyPtr diskManagerProxy,
    TDiskInfoProviderConfigPtr config,
    TDiskScopeConfigPtr diskScope)
{
    return New<TDiskInfoProvider>(
        std::move(diskManagerProxy),
        std::move(config),
        std::move(diskScope));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDiskManager
