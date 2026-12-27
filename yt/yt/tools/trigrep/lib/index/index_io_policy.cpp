#include "index_io_policy.h"

#include <library/cpp/yt/string/format.h>

#include <sys/stat.h>
#include <sys/sysmacros.h>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

namespace {

std::optional<bool> TryReadRotationalFlag(const std::string& path)
{
    TFileHandle handle(path.c_str(), OpenExisting | RdOnly | CloseOnExec);
    if (!handle.IsOpen()) {
        return std::nullopt;
    }
    char flag = 0;
    if (handle.Read(&flag, sizeof(flag)) != sizeof(flag)) {
        return std::nullopt;
    }
    if (flag == '0') {
        return false;
    }
    if (flag == '1') {
        return true;
    }
    return std::nullopt;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::optional<bool> FindDeviceRotationalFlag(const TFile& file, const std::string& sysfsRoot)
{
    struct stat status;
    if (::fstat(file.GetHandle(), &status) != 0) {
        return std::nullopt;
    }
    std::string device = Format("%v/dev/block/%v:%v", sysfsRoot, major(status.st_dev), minor(status.st_dev));
    if (auto rotational = TryReadRotationalFlag(device + "/queue/rotational")) {
        return rotational;
    }
    return TryReadRotationalFlag(device + "/../queue/rotational");
}

EIndexIOPolicy ResolveIndexIOPolicy(EIndexIOPolicy configured, const TFile& index, const std::string& sysfsRoot)
{
    if (configured != EIndexIOPolicy::Auto) {
        return configured;
    }
    return FindDeviceRotationalFlag(index, sysfsRoot).value_or(true)
        ? EIndexIOPolicy::Hdd
        : EIndexIOPolicy::Ssd;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
