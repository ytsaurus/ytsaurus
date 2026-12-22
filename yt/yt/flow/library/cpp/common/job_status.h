#pragma once

#include "public.h"
#include "stream_inflight.h"

#include <yt/yt/flow/library/cpp/common/proto/job_status.pb.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <util/generic/function_ref.h>

#include <span>
#include <string_view>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TJobEntityLimitStatus;

void ToProto(NProto::TJobStatus::TNodePerformanceMetrics* proto, const TNodePerformanceMetrics& metrics);
void ToProto(NProto::TJobStatus::TInputMetrics* proto, const TNodeInputMetrics& metrics);
void FromProto(TNodeInputMetrics* metrics, const NProto::TJobStatus::TInputMetrics& proto);
void ToProto(NProto::TJobStatus::TProcessingObservation* proto, const TProcessingObservation& value);
void FromProto(TProcessingObservation* value, const NProto::TJobStatus::TProcessingObservation& proto);
void ToProto(NProto::TJobStatus::TInflightMetrics* proto, const TInflightMetrics& metrics);
void FromProto(TInflightMetrics* metrics, const NProto::TJobStatus::TInflightMetrics& proto);
void ToProto(NProto::TJobStatus::TJobEntityLimitStatus* proto, const TJobEntityLimitStatus& value);
void FromProto(TJobEntityLimitStatus* value, const NProto::TJobStatus::TJobEntityLimitStatus& proto);
void ToProto(NProto::TJobStatus::TPartitionStatus* proto, const TComputationPartitionStatus& status);
void ToProto(NProto::TJobStatus::TTraverse* proto, const TNodeTraverseData& node);
void FromProto(TStreamTraverseData* stream, const NProto::TJobStatus::TStream& proto);
void ToProto(NProto::TJobStatus::TObservedKeys* proto, const THashMap<TKey, TInstant>& keys);
void FromProto(THashMap<TKey, TInstant>* keys, const NProto::TJobStatus::TObservedKeys& proto);

//! The returned status keeps |arena| alive, or owns its storage if |arena| is null.
TWorkerJobStatusPtr CreateWorkerJobStatus(const TProtobufArenaPtr& arena);

void FillJobStatus(NProto::TJobStatus* status, const TComputationStatus& computation, EProgressMode mode);
void ValidateJobStatus(const NProto::TJobStatus& status);
TKey DecodeJobStatusKey(const TProtobufString& data);
NYTree::IMapNodePtr TryParsePartitionStatus(TStringBuf data, TStringBuf field, const TPartitionId& partitionId);

const NProto::TJobStatus::TStream* FindJobStream(const NProto::TJobStatus::TStreams& streams, std::string_view streamId);
NProto::TJobStatus::TStream& GetOrCreateJobStream(NProto::TJobStatus::TStreams* streams, std::string_view streamId);

void SetInflightHistory(NProto::TJobStatus* job, std::span<const TInflightPointPtr> history);
std::vector<TInflightPointPtr> ExtractInflightHistory(NProto::TJobStatus* job);
const NProto::TJobStatus::TInflightPoint* GetLatestInflightPoint(const NProto::TJobStatus& job);
TInflightPointPtr DecodeInflightPoint(const NProto::TJobStatus& job, const NProto::TJobStatus::TInflightPoint& point);

////////////////////////////////////////////////////////////////////////////////

//! Returns false for malformed groups or if the visitor rejects a bound.
bool VisitInflightBounds(
    const NProto::TJobStatus& job,
    const NProto::TJobStatus::TInflightPoint& point,
    TFunctionRef<bool(std::string_view, const TStreamInflightBounds&)> visit);

////////////////////////////////////////////////////////////////////////////////

//! Keeps the last partition report alive even when the current job changes.
class TTraverseSnapshot
{
public:
    TTraverseSnapshot() = default;
    explicit TTraverseSnapshot(TJobStatusPtr status);

    explicit operator bool() const;
    const NProto::TJobStatus::TTraverse& operator*() const;
    const NProto::TJobStatus::TTraverse* operator->() const;
    const NProto::TJobStatus::TStream& GetStream(const TStreamId& streamId) const;

    bool operator==(const TTraverseSnapshot&) const = default;

    static TTraverseSnapshot FromNode(const TNodeTraverseData& node);

private:
    TIntrusivePtr<const TJobStatus> Status_;
};

void Serialize(const TTraverseSnapshot& snapshot, NYson::IYsonConsumer* consumer);
void Deserialize(TTraverseSnapshot& snapshot, const NYTree::INodePtr& node);
void Deserialize(TTraverseSnapshot& snapshot, NYson::TYsonPullParserCursor* cursor);

////////////////////////////////////////////////////////////////////////////////

namespace NProto {

////////////////////////////////////////////////////////////////////////////////

void Deserialize(NFlow::TJobStatus& status, const NYTree::INodePtr& node);
void Deserialize(NFlow::TJobStatus& status, NYson::TYsonPullParserCursor* cursor);

////////////////////////////////////////////////////////////////////////////////

} // namespace NProto

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
