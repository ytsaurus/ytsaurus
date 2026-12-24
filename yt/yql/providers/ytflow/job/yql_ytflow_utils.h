#pragma once

#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <optional>

namespace NYql::NYtflow {

using TOutputInfo = TVector<NYT::NFlow::TStreamSpecs::TStreamIdAndSchema>;

THashMap<ui32, TOutputInfo> BuildOutputInfosByOutputIndex(
    const THashMap<NYT::NFlow::TStreamId, TString>& outputIndicesByStreamId,
    const NYT::NFlow::TComputationStreamSpecStorage& streamSpecStorage);

std::optional<double> TryGetCpuToVCpuFactor();

} // namespace NYql::NYtflow
