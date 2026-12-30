#pragma once
#include "public.h"
#include <yt/yt/flow/library/cpp/common/companion_state_adapter.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/output_collector.h>
#include <yt/yt/flow/library/cpp/common/timer.h>

#include <yt/yt/core/actions/callback.h>
#include <yt/yt/core/misc/error.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <library/cpp/yt/yson_string/string.h>

#include <variant>

namespace NYT::NFlow::NProto::NCompanion {

class TCompanionResourceInstanceReference;
class TMessageIdSuffix;
class TStateTimestamp;

} // namespace NYT::NFlow::NProto::NCompanion

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

//! Exact resource instance required by a job or another companion resource.
struct TCompanionResourceInstanceReference
    : public NYTree::TYsonStructLite
{
    TResourceId ResourceId;
    TResourceInstanceId IncarnationId;
    ui64 ConfigurationGeneration{};
    std::optional<TResourceId> Alias;

    bool operator==(const TCompanionResourceInstanceReference&) const = default;

    REGISTER_YSON_STRUCT_LITE(TCompanionResourceInstanceReference);

    static void Register(TRegistrar registrar);
};

void ToProto(
    NProto::NCompanion::TCompanionResourceInstanceReference* protoReference,
    const TCompanionResourceInstanceReference& reference);

void FromProto(
    TCompanionResourceInstanceReference* reference,
    const NProto::NCompanion::TCompanionResourceInstanceReference& protoReference);

void ToProto(
    NProto::NCompanion::TMessageIdSuffix* protoSuffix,
    const TOutputMessageIdSuffix& suffix);

TOutputMessageIdSuffix FromProto(
    const NProto::NCompanion::TMessageIdSuffix& protoSuffix);

////////////////////////////////////////////////////////////////////////////////

void ToProto(
    NProto::NCompanion::TStateTimestamp* protoTimestamp,
    const TCompanionStateTimestamp& timestamp);

void FromProto(
    TCompanionStateTimestamp* timestamp,
    const NProto::NCompanion::TStateTimestamp& protoTimestamp);

////////////////////////////////////////////////////////////////////////////////

//! Creates local stream specs enriched with source stream schemas.
TStreamSpecsPtr CreateLocalStreamSpecs(
    const THashMap<TStreamId, NTableClient::TTableSchemaPtr>& sourceStreamsSchemas,
    const THashSet<TStreamId>& outputStreamIds,
    const TStreamSpecsPtr& streamSpecs);

////////////////////////////////////////////////////////////////////////////////

struct TCompanionState
    : public NYTree::TYsonStruct
{
    std::optional<std::string> Payload;

    REGISTER_YSON_STRUCT(TCompanionState);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

template <typename TStatePayload>
struct TStateItem
{
    TKey Key;
    bool Reset{};
    TStatePayload State;
};

template <typename TStatePayload>
struct TStateHolder
{
    TStateName StateName;
    std::vector<TStateItem<TStatePayload>> StateItems;
    NTableClient::TTableSchemaPtr Schema;
    //! Wire format of the item payloads; non-default formats are gated by the
    //! companion's advertised supported_state_formats.
    EStateFormat Format = EStateFormat::SimpleRow;
    //! Fully qualified proto message name of the payloads; set for #EStateFormat::Proto.
    std::string ProtoType;
    TCompanionStateTimestamp Timestamp;
};

struct TStreamWatermark
{
    TStreamId StreamId;
    TSystemTimestamp EventWatermark;
    TSystemTimestamp SystemWatermark;
};

struct TNewTimer
{
    TSystemTimestamp TriggerTimestamp;
    std::optional<TSystemTimestamp> EventTimestamp;
    std::optional<TStreamId> StreamId;
};

struct TCompanionThrottlerAttempt
{
    NDistributedThrottler::IJobThrottlerFactoryPtr Factory;
    TInstant Deadline;
    TFuture<void> SessionExit;
    TCancelableContextPtr Cancellation;
    TClosure Close;
};

struct TCompanionProcessRequest
    : public TRefCounted
{
    TJobId JobId;
    TComputationId ComputationId;
    std::vector<TInputMessageConstPtr> Messages;
    std::vector<TInputTimerConstPtr> Timers;
    std::vector<TInputVisitConstPtr> Visits;
    THashMap<TStateName, TStateHolder<std::string>> InternalStates;
    //! External state payloads are pre-encoded by ICompanionStateAdapter; the wire
    //! carries them verbatim, and the ref travels uncopied to the serializer.
    THashMap<TStateName, TStateHolder<TSharedRef>> ExternalStates;
    //! Read-only external state joined from another computation. Sent in the request only;
    //! never written back.
    THashMap<TStateName, TStateHolder<TSharedRef>> JoinedExternalStates;
    std::vector<TStreamWatermark> Watermarks;
    //! The epoch snapshot used to serialize alignment group watermarks.
    TWatermarkStatePtr WatermarkState;
    // Flag indicating that companion client should send JobInfo along with request.
    bool SendJobInfo{};
    TComputationSpecPtr ComputationSpec;
    TDynamicComputationSpecPtr DynamicComputationSpec;
    //! Exact direct and transitive resources hosted in the companion.
    std::vector<TCompanionResourceInstanceReference> CompanionResources;
    //! Partition the job serves; travels in the job info.
    std::optional<TPartitionId> PartitionId;
    //! Epoch timestamp and sequence number exposed through the companion runtime context.
    std::optional<TSystemTimestamp> CurrentTimestamp;
    std::optional<TUniqueSeqNo> EpochUniqueSeqNo;
    // StreamSpecs for JobInfo publishing.
    TStreamSpecsPtr JobStreamSpecs;
    // StreamSpecs for streams overriding at source computations.
    TStreamSpecsPtr OverrideStreamSpecs;

    bool NoThrottlers = false;

    //! Grants throttler access for one ProcessBatch attempt when supported by the companion.
    TCallback<TCompanionThrottlerAttempt(TInstant deadline)> OpenThrottlerAttempt;

    //! Returns TStreamSpecsPtr for message serialization and deserialization.
    TStreamSpecsPtr GetMessageStreamSpecs() const;
};

DEFINE_REFCOUNTED_TYPE(TCompanionProcessRequest);

struct TCompanionResponseGroup
{
    std::vector<TMessage> Messages;
    //! Per-message distribute flag, aligned with Messages. Empty means "distribute all".
    std::vector<bool> Distribute;
    //! Per-message message ID suffix selector, aligned with Messages.
    std::vector<TOutputMessageIdSuffix> MessageIdSuffixes;
    std::vector<TNewTimer> Timers;
    std::vector<TMessageId> ParentIds;
};

struct TCompanionResponse
    : public TRefCounted
{
    ECompanionResponseStatus Status{};
    std::vector<TCompanionResponseGroup> Groups;
    std::vector<TStateHolder<std::string>> InternalStates;
    std::vector<TStateHolder<TSharedRef>> ExternalStates;
};

DEFINE_REFCOUNTED_TYPE(TCompanionResponse);

////////////////////////////////////////////////////////////////////////////////

struct TCompanionComputationInfo
    : public NYTree::TYsonStruct
{
    TComputationId ComputationId;
    ECompanionComputationType CompanionComputationType{};
    //! State wire formats the companion SDK can decode, by #EStateFormat name
    //! (e.g. "simple_row", "proto"). Old SDKs advertise nothing and default to
    //! simple rows only; unknown names are ignored by the worker.
    std::vector<std::string> SupportedStateFormats;
    //! Whether the companion resolves the |function_ids| computation parameter.
    //! Old SDKs advertise nothing and do not.
    bool SupportsFunctionIds = false;

    REGISTER_YSON_STRUCT(TCompanionComputationInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCompanionComputationInfo);

struct TCompanionInfo
    : public NYTree::TYsonStruct
{
    //! Process serving the client channel used for this request.
    std::optional<i64> ProcessId;
    bool SupportsThrottlerCallbacks = false;
    size_t MaxBatchRequestSize = MaxCompanionBatchRpcSize;
    THashMap<TComputationId, TCompanionComputationInfoPtr> Computations;

    REGISTER_YSON_STRUCT(TCompanionInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCompanionInfo);

////////////////////////////////////////////////////////////////////////////////

struct TCompanionPutJobRequest
    : public TRefCounted
{
    TJobId JobId;
    TComputationId ComputationId;
    TComputationSpecPtr ComputationSpec;
    TDynamicComputationSpecPtr DynamicComputationSpec;
    TStreamSpecsPtr JobStreamSpecs;
    //! Exact direct and transitive resources hosted in the companion.
    std::vector<TCompanionResourceInstanceReference> CompanionResources;
    //! Partition the job serves.
    std::optional<TPartitionId> PartitionId;
};

DEFINE_REFCOUNTED_TYPE(TCompanionPutJobRequest);

struct TCompanionPutJobResponse
    : public TRefCounted
{
    ECompanionResponseStatus Status{};
};

DEFINE_REFCOUNTED_TYPE(TCompanionPutJobResponse);

////////////////////////////////////////////////////////////////////////////////

struct TCompanionResourceExecuteResponse
    : public TRefCounted
{
    ECompanionResourceExecuteStatus Status{};
    TError Error;
    //! Per-command result, if the companion returned one.
    NYson::TYsonString Result;
};

DEFINE_REFCOUNTED_TYPE(TCompanionResourceExecuteResponse);

////////////////////////////////////////////////////////////////////////////////

struct TOrderedSourcePartitionQuery
{
    int PartitionIndex = 0;
    bool Finite = false;
    std::optional<std::string> ReadStartToken;
};

struct TOrderedSourcePartitionInfo
{
    i64 ConsumerOffset = 0;
    i64 AvailableFrom = 0;
    //! Exclusive end offset. For a finite read, omit it until the end can be confirmed.
    //! Even with the same #ReadStartToken, subsequent descriptions must eventually
    //! cover every offset returned by #Read, or the finite source cannot finish.
    std::optional<i64> EndOffset;
    //! Required for finite reads. Echo the query token when supplied, even if it is empty.
    std::optional<std::string> ReadStartToken;
};

struct TOrderedSourceReadRequest
{
    int PartitionIndex = 0;
    i64 FromOffset = 0;
    std::optional<i64> UntilOffsetExclusive;
    int MaxRows = 0;
    //! Soft limit on the total serialized payload size. The server includes the record
    //! that exceeds this limit if the entire response, including the schema and record
    //! metadata, still fits within the hard RPC size limit.
    i64 MaxBytes = 0;
};

template <class TPayloadType>
struct TOrderedSourceRecord
{
    i64 Offset = 0;
    TSystemTimestamp WriteTimestamp{};
    TSystemTimestamp EventTimestamp{};
    std::optional<ui64> WriteTimeMilliseconds;
    std::optional<TSystemTimestamp> EventWatermark;
    //! Absent for a pure heartbeat.
    std::optional<TPayloadType> Payload;
};

struct TCompanionOrderedSourceExecuteRequest
    : public TRefCounted
{
    struct TListPartitions
    { };

    struct TAdvanceConsumer
    {
        int PartitionIndex = 0;
        i64 TargetOffset = 0;
    };

    std::string ConnectorClass;
    //! Serialized YSON map. The client sends an empty map if omitted.
    NYson::TYsonString Parameters;
    std::vector<std::string> SourceIdentity;
    std::variant<TListPartitions, TOrderedSourcePartitionQuery, TOrderedSourceReadRequest, TAdvanceConsumer> Operation;
};

DEFINE_REFCOUNTED_TYPE(TCompanionOrderedSourceExecuteRequest);

struct TCompanionOrderedSourceExecuteResponse
    : public TRefCounted
{
    struct TListPartitions
    {
        std::vector<int> PartitionIndexes;
    };

    struct TRead
    {
        //! The caller can reuse the schema and decode only the rows it consumes.
        NYson::TYsonString Schema;
        std::vector<TOrderedSourceRecord<std::string>> Records;
    };

    struct TAdvanceConsumer
    {
        i64 ConfirmedOffset = 0;
    };

    bool ReplayStable = false;
    std::variant<TError, TListPartitions, TOrderedSourcePartitionInfo, TRead, TAdvanceConsumer> Result;
};

DEFINE_REFCOUNTED_TYPE(TCompanionOrderedSourceExecuteResponse);

////////////////////////////////////////////////////////////////////////////////

//! Argument of the "init" resource command: the full static and dynamic resource specs.
struct TInitResourceCommandArg
    : public NYTree::TYsonStructLite
{
    TResourceSpecPtr Spec;
    TDynamicResourceSpecPtr DynamicSpec;
    TResourceInstanceId IncarnationId;
    ui64 IncarnationGeneration{};
    ui64 ConfigurationGeneration{};
    std::vector<TCompanionResourceInstanceReference> Dependencies;
    //! Worker-prepared revision exposed to the companion resource.
    TResourceRevisionPtr ResourceRevision;

    REGISTER_YSON_STRUCT_LITE(TInitResourceCommandArg);

    static void Register(TRegistrar registrar);
};

//! Argument of the "unload" resource command.
struct TUnloadResourceCommandArg
    : public NYTree::TYsonStructLite
{
    TResourceInstanceId IncarnationId;
    ui64 IncarnationGeneration{};

    REGISTER_YSON_STRUCT_LITE(TUnloadResourceCommandArg);

    static void Register(TRegistrar registrar);
};

} // namespace NYT::NFlow::NCompanion
