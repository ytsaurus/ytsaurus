#pragma once

#include "public.h"

#include <util/system/file.h>

#include <optional>
#include <string>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

//! Reads <sysfsRoot>/dev/block/<major>:<minor>/queue/rotational of the file's device,
//! or ../queue/rotational for a partition; nullopt when neither exists.
std::optional<bool> FindDeviceRotationalFlag(const TFile& file, const std::string& sysfsRoot);

EIndexIOPolicy ResolveIndexIOPolicy(EIndexIOPolicy configured, const TFile& index, const std::string& sysfsRoot = "/sys");

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
