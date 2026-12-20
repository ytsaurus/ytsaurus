#pragma once

#include <yt/yt/flow/library/cpp/common/public.h>

#include <yt/yt/client/table_client/public.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <optional>

namespace NYql::NYtflow {

struct TOutputInfo
{
    NYT::NTableClient::TTableSchemaPtr Schema;
    TVector<NYT::NFlow::TStreamId> StreamIds;
};

THashMap<ui32, TOutputInfo> BuildOutputInfosByOutputIndex(
    const THashMap<NYT::NFlow::TStreamId, TString>& outputIndicesByStreamId,
    const NYT::NFlow::TComputationStreamSpecStorage& streamSpecStorage);

std::optional<double> TryGetCpuToVCpuFactor();

} // namespace NYql::NYtflow
