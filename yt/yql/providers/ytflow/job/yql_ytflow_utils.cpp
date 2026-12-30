#include "yql_ytflow_utils.h"

#include <yql/essentials/utils/yql_panic.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <library/cpp/yt/string/format.h>

#include <util/string/cast.h>

#include <util/system/compiler.h>


namespace NYql::NYtflow {

THashMap<ui32, TOutputInfo> BuildOutputInfosByOutputIndex(
    const THashMap<NYT::NFlow::TStreamId, TString>& outputIndicesByStreamId,
    const NYT::NFlow::TComputationStreamSpecStorage& streamSpecStorage)
{
    THashMap<ui32, TOutputInfo> outputInfosByOutputIndex;

    for (const auto& [streamId, outputIndexString] : outputIndicesByStreamId) {
        const auto outputIndex = FromString<ui32>(outputIndexString);
        auto& outputInfo = outputInfosByOutputIndex[outputIndex];
        auto schema = streamSpecStorage.GetSchema(streamId);

        if (!outputInfo.empty()) {
            const auto& expectedSchema = outputInfo.front().Schema;
            YQL_ENSURE(*expectedSchema == *schema,
                "Output schema mismatch for output index " << outputIndex
                    << " (stream " << streamId
                    << "): " << NYT::Format("%v", *schema) << " (got) != "
                    << NYT::Format("%v", *expectedSchema) << " (expected)");
        }

        outputInfo.push_back({streamId, std::move(schema)});
    }

    return outputInfosByOutputIndex;
}

std::optional<double> TryGetCpuToVCpuFactor()
{
    try {
        static const auto ytEnv = "YT_CPU_TO_VCPU_FACTOR";
        if (const char* cpuToVCpuFactorFromYt = std::getenv(ytEnv)) {
            double cpuToVCpuFactor = FromString(cpuToVCpuFactorFromYt);
            return cpuToVCpuFactor;
        }
    } catch (const std::exception& ex) {
        Y_UNUSED(ex);
    }

    return std::nullopt;
}

} // namespace NYql::NYtflow
