#include "marker_validation.h"

#include <yt/yt/core/ytree/attributes.h>
#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/helpers.h>
#include <yt/yt/core/ytree/node.h>

namespace NYT::NFlow {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

i64 ValidatePipelineFormatVersion(const INodePtr& versionNode)
{
    if (!versionNode) {
        THROW_ERROR_EXCEPTION(
            NFlow::EErrorCode::NotAFlowPipeline,
            "Node is not a Flow pipeline; attribute %Qv is missing",
            PipelineFormatVersionAttribute);
    }

    // Only scalars go into the error: it is serialized into an HTTP header, and the node may be arbitrarily large.
    auto throwUnsupported = [] (auto actualMarker) {
        THROW_ERROR_EXCEPTION(
            NFlow::EErrorCode::UnsupportedFlowPipelineFormat,
            "Unsupported Flow pipeline format marker")
            .With("expected_marker", CurrentPipelineFormatVersion)
            .With("actual_marker", actualMarker);
    };

    switch (versionNode->GetType()) {
        case ENodeType::Int64:
            if (auto value = versionNode->AsInt64()->GetValue(); value != CurrentPipelineFormatVersion) {
                throwUnsupported(value);
            }
            break;
        case ENodeType::Uint64:
            if (auto value = versionNode->AsUint64()->GetValue(); value != static_cast<ui64>(CurrentPipelineFormatVersion)) {
                throwUnsupported(value);
            }
            break;
        default:
            THROW_ERROR_EXCEPTION(
                NFlow::EErrorCode::NotAFlowPipeline,
                "Node is not a Flow pipeline; attribute %Qv is not an integer",
                PipelineFormatVersionAttribute)
                .With("actual_marker_type", versionNode->GetType());
    }

    return CurrentPipelineFormatVersion;
}

} // namespace

i64 ValidatePipelineFormatVersion(const IAttributeDictionary& attributes)
{
    auto versionYson = attributes.FindYson(PipelineFormatVersionAttribute);
    return ValidatePipelineFormatVersion(versionYson
            ? ConvertToNode(versionYson)
            : nullptr);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
