#pragma once

#include "engine.h"

#include <yt/yt/ytlib/query_tracker_client/records/query.record.h>

#include <yt/yt/client/api/client.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/ypath/public.h>

#include <yt/yt/core/yson/string.h>

namespace NYT::NQueryTracker {

////////////////////////////////////////////////////////////////////////////////

struct TWireRowset
{
    TSharedRef Rowset;
    bool IsTruncated = false;
    NYson::TYsonString FullResult;
};

struct TRowset
{
    NApi::IUnversionedRowsetPtr Rowset;
    bool IsTruncated = false;
    NYson::TYsonString FullResult;
};

struct TQueryResultData
{
    TErrorOr<TWireRowset> WireRowset;
    NYson::TYsonString RawResult;
    bool IsRawTruncated = false;
};

////////////////////////////////////////////////////////////////////////////////

class TQueryHandlerBase
    : public IQueryHandler
{
public:
    TQueryHandlerBase(
        const NApi::IClientPtr& stateClient,
        const NYPath::TYPath& stateRoot,
        const IInvokerPtr controlInvoker,
        const TEngineConfigBasePtr& config,
        const NQueryTrackerClient::NRecords::TActiveQuery& activeQuery);

    //! Starts a transaction and validates that by the moment of its start timestamp,
    //! incarnation of a query is still the same. Context switch happens inside.
    std::pair<NApi::ITransactionPtr, NQueryTrackerClient::NRecords::TActiveQuery> StartIncarnationTransaction(EQueryState previousState = EQueryState::Running) const;

protected:
    const NApi::IClientPtr StateClient_;
    const NYPath::TYPath StateRoot_;
    const IInvokerPtr ControlInvoker_;
    const TEngineConfigBasePtr Config_;
    const std::string Query_;
    const TQueryId QueryId_;
    const i64 Incarnation_;
    const std::string User_;
    const EQueryEngine Engine_;
    const std::optional<NYson::TYsonString> AccessControlObjects_;
    const NYTree::INodePtr SettingsNode_;
    const bool IsIndexed_;
    const TInstant AcquisitionTime_;

    const NLogging::TLogger Logger;

    const NConcurrency::TPeriodicExecutorPtr ProgressWriter_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, ProgressSpinLock_);
    NYson::TYsonString Progress_ = NYson::TYsonString(TString("{}"));
    std::optional<TError> Issues_;
    int ProgressVersion_ = 0;
    int LastSavedProgressVersion_ = 0;

    std::optional<TInstant> LastStateChange_;
    THashMap<EQueryState, TDuration> StateTimes_;

    std::optional<std::string> AssignedEngine_;

    void StartProgressWriter();
    TFuture<void> StopProgressWriter();

    void OnProgress(NYson::TYsonString progress, std::optional<TError> issues = std::nullopt);

    void OnQueryStarted();
    void OnQueryStarted(std::optional<std::string> assignedEngine);
    void OnQueryThrottled();
    void OnQueryFailed(const TError& error, std::optional<TError> issues = std::nullopt);
    void OnQueryCompleted(const std::vector<TErrorOr<TRowset>>& rowsetOrErrors);
    void OnQueryCompletedWire(
        const std::vector<TQueryResultData>& results,
        std::optional<TError> issues = std::nullopt);

    void WriteProgress();
    virtual bool TryWriteProgress();
    bool OnProgressWriteFailed(const std::exception& ex);
    bool TryWriteQueryState(
        EQueryState state,
        EQueryState previousState,
        const TError& error,
        const std::vector<TQueryResultData>& results,
        std::optional<TError> issues);

    NYson::TYsonString SetYsonAttribute(const NYson::TYsonString& to, const std::string& key, const NYson::TYsonString& value);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryTracker
