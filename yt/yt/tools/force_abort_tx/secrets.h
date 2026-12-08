#pragma once

#include <util/generic/hash.h>

#include <optional>
#include <string>

std::optional<std::string> TryGetClientSecret(std::string cluster);
