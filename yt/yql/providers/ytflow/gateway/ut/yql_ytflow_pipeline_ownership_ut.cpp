#include <yt/yql/providers/ytflow/gateway/yql_ytflow_pipeline_ownership.h>

#include <yt/yt/flow/library/cpp/client/public.h>

#include <yt/yt/client/unittests/mock/client.h>
#include <yt/yt/client/unittests/mock/transaction.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/ytree/attributes.h>
#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/yt/memory/weak_ptr.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <optional>
#include <string>

namespace NYql::NYtflow::NPrivate {

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NYT;
using namespace NYT::NApi;
using namespace NYT::NConcurrency;
using namespace NYT::NCypressClient;
using namespace NYT::NObjectClient;
using namespace NYT::NTransactionClient;
using namespace NYT::NYPath;
using namespace NYT::NYson;
using namespace NYT::NYTree;

using testing::_;
using testing::InSequence;
using testing::StrictMock;

////////////////////////////////////////////////////////////////////////////////

constexpr TErrorCode InjectedErrorCode{47123};
constexpr TErrorCode AbortErrorCode{47124};
constexpr i64 CurrentFormatVersion = NFlow::CurrentPipelineFormatVersion;

class TYqlPipelineOwnershipTest
    : public testing::Test
{
protected:
    const TDuration RpcTimeout_ = TDuration::Seconds(17);
    const TNodeId RootId_ = TGuid::Create();
    const TNodeId MarkerId_ = TGuid::Create();
    const TNodeId MasterLockId_ = TGuid::Create();
    const NYT::TIntrusivePtr<StrictMock<TMockTransaction>> Bootstrap_ = New<StrictMock<TMockTransaction>>();
    const TActionQueuePtr Queue_ = New<TActionQueue>(/*threadName*/ "OwnershipTest");

    NYT::TIntrusivePtr<StrictMock<TMockClient>> Client_ = New<StrictMock<TMockClient>>();
    NYT::TIntrusivePtr<StrictMock<TMockTransaction>> Transaction_ = New<StrictMock<TMockTransaction>>();

    TYPath PipelinePath_ = "//pipelines/test";
    TYPath MarkerPath_ = PipelinePath_ + "/yql_ytflow";
    TYPath MasterLockPath_ = MarkerPath_ + "/master_lock";

    TFuture<std::optional<TLockedYqlPipelineRoot>> AcquireAsync(EPipelineCreateMode mode = EPipelineCreateMode::Replace)
    {
        return AcquireYqlPipelineMasterLock(
            Client_,
            Transaction_,
            PipelinePath_,
            mode,
            RpcTimeout_,
            Queue_->GetInvoker());
    }

    TFuture<void> AcquireAndInitializeAsync()
    {
        return AcquireAsync().Apply(BIND([this] (const std::optional<TLockedYqlPipelineRoot>& root) {
            return InitializeYqlPipelineFormatVersion(Client_, PipelinePath_, root.value(), RpcTimeout_, Queue_->GetInvoker());
        }).AsyncVia(Queue_->GetInvoker()));
    }

    TError Acquire()
    {
        return AcquireAsync()
            .AsVoid()
            .BlockingGet();
    }

    void WaitForInvokerBarrier()
    {
        BIND([] { })
            .AsyncVia(Queue_->GetInvoker())
            .Run()
            .BlockingGet()
            .ThrowOnError();
    }

    void ExpectRootRead(const TErrorOr<TYsonString>& resultOrError)
    {
        EXPECT_CALL(*Client_, GetNode(PipelinePath_ + "/@id", _))
            .WillOnce([this, resultOrError] (const TYPath&, const TGetNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                return MakeFuture(resultOrError);
            });
    }

    void ExpectExistingRoot()
    {
        ExpectRootRead(ConvertToYsonString(RootId_));
    }

    void ExpectAbsentRoot()
    {
        ExpectRootRead(TError(NYTree::EErrorCode::ResolveError, "Missing root"));
    }

    void SetPipelinePath(const TYPath& path)
    {
        PipelinePath_ = path;
        MarkerPath_ = path + "/yql_ytflow";
        MasterLockPath_ = MarkerPath_ + "/master_lock";
    }

    void ExpectResolvedPath(TMockTransaction* transaction, TNodeId rootId, const TYPath& resolvedPath)
    {
        EXPECT_CALL(*transaction, GetNode(Format("#%v/@path", rootId), _))
            .WillOnce([this, resolvedPath] (const TYPath&, const TGetNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                return MakeFuture(ConvertToYsonString(resolvedPath));
            });
    }

    void ExpectRootLock(TNodeId lockedRootId, std::optional<TYPath> resolvedPath = std::nullopt)
    {
        EXPECT_CALL(*Transaction_, LockNode(PipelinePath_, ELockMode::Shared, _))
            .WillOnce([this, lockedRootId] (const TYPath&, ELockMode, const TLockNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                EXPECT_FALSE(options.Waitable);
                EXPECT_EQ(options.ChildKey, "yql_ytflow");
                EXPECT_FALSE(options.AttributeKey);
                return MakeFuture(TLockNodeResult{.NodeId = lockedRootId});
            });
        if (lockedRootId == RootId_) {
            ExpectResolvedPath(Transaction_.Get(), lockedRootId, resolvedPath.value_or(PipelinePath_));
        }
    }

    void ExpectFormatVersion(std::optional<i64> formatVersion)
    {
        EXPECT_CALL(*Transaction_, GetNode(Format("#%v/@pipeline_format_version", RootId_), _))
            .WillOnce([this, formatVersion] (const TYPath&, const TGetNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                if (formatVersion) {
                    return MakeFuture(ConvertToYsonString(*formatVersion));
                }
                return MakeFuture<TYsonString>(
                    TError(NYTree::EErrorCode::ResolveError, "Missing format version"));
            });
    }

    void ExpectMarkerRead(const TErrorOr<TYsonString>& resultOrError)
    {
        EXPECT_CALL(*Transaction_, GetNode(Format("#%v/yql_ytflow&/@type", RootId_), _))
            .WillOnce([this, resultOrError] (const TYPath&, const TGetNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                return MakeFuture(resultOrError);
            });
    }

    void ExpectInspection(std::optional<i64> formatVersion, std::optional<std::string> markerType)
    {
        ExpectFormatVersion(formatVersion);
        if (markerType) {
            ExpectMarkerRead(ConvertToYsonString(*markerType));
        } else {
            ExpectMarkerRead(TError(NYTree::EErrorCode::ResolveError, "Missing ownership marker"));
        }
    }

    void ExpectMasterLock(const TError& error = {})
    {
        EXPECT_CALL(*Client_, CreateNode(MasterLockPath_, EObjectType::Document, _))
            .WillOnce([this] (const TYPath&, EObjectType, const TCreateNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                EXPECT_TRUE(options.IgnoreExisting);
                EXPECT_FALSE(options.Recursive);
                return MakeFuture(MasterLockId_);
            });
        EXPECT_CALL(*Transaction_, LockNode(MasterLockPath_, ELockMode::Exclusive, _))
            .WillOnce([this, error] (const TYPath&, ELockMode, const TLockNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                EXPECT_FALSE(options.Waitable);
                EXPECT_FALSE(options.ChildKey);
                EXPECT_FALSE(options.AttributeKey);

                if (!error.IsOK()) {
                    return MakeFuture<TLockNodeResult>(error);
                }

                return MakeFuture(TLockNodeResult{.NodeId = MasterLockId_});
            });
    }

    void ExpectClientFormatRead(const TErrorOr<TYsonString>& resultOrError)
    {
        EXPECT_CALL(*Client_, GetNode(PipelinePath_ + "/@pipeline_format_version", _))
            .WillOnce([this, resultOrError] (const TYPath&, const TGetNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                EXPECT_EQ(options.TransactionId, NullTransactionId);
                return MakeFuture(resultOrError);
            });
    }

    void ExpectFormatInitialization(const TError& error = {})
    {
        ExpectClientFormatRead(TError(NYTree::EErrorCode::ResolveError, "Missing format version"));
        EXPECT_CALL(*Client_, SetNode(PipelinePath_ + "/@pipeline_format_version", _, _))
            .WillOnce([this, error] (const TYPath&, const TYsonString& value, const TSetNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                EXPECT_EQ(options.TransactionId, NullTransactionId);
                EXPECT_EQ(ConvertTo<i64>(value), CurrentFormatVersion);
                return MakeFuture<void>(error);
            });
    }

    void ExpectBootstrapStart()
    {
        EXPECT_CALL(*Client_, StartTransaction(ETransactionType::Master, _))
            .WillOnce([this] (ETransactionType, const TTransactionStartOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                return MakeFuture<ITransactionPtr>(Bootstrap_);
            });
    }

    void ExpectBootstrapRoot(const TErrorOr<TNodeId>& resultOrError, std::optional<TYPath> resolvedPath = std::nullopt)
    {
        EXPECT_CALL(*Bootstrap_, CreateNode(PipelinePath_, EObjectType::MapNode, _))
            .WillOnce([this, resultOrError] (const TYPath&, EObjectType, const TCreateNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                EXPECT_TRUE(options.Recursive);
                EXPECT_FALSE(options.IgnoreExisting);
                EXPECT_TRUE(options.Attributes);

                if (options.Attributes) {
                    EXPECT_EQ(
                        options.Attributes->Get<i64>(NFlow::PipelineFormatVersionAttribute),
                        CurrentFormatVersion);
                }

                return MakeFuture(resultOrError);
            });
        if (resultOrError.IsOK()) {
            ExpectResolvedPath(Bootstrap_.Get(), resultOrError.Value(), resolvedPath.value_or(PipelinePath_));
        }
    }

    void ExpectBootstrapMarker(const TErrorOr<TNodeId>& resultOrError)
    {
        EXPECT_CALL(*Bootstrap_, CreateNode(MarkerPath_, EObjectType::MapNode, _))
            .WillOnce([this, resultOrError] (const TYPath&, EObjectType, const TCreateNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                EXPECT_FALSE(options.Recursive);
                EXPECT_FALSE(options.IgnoreExisting);
                return MakeFuture(resultOrError);
            });
    }

    void ExpectBootstrapCommit(const TErrorOr<TTransactionCommitResult>& resultOrError)
    {
        EXPECT_CALL(*Bootstrap_, Commit(_))
            .WillOnce([resultOrError] (const TTransactionCommitOptions&) {
                return MakeFuture(resultOrError);
            });
    }

    void ExpectConditionalClaim(const TErrorOr<TNodeId>& result)
    {
        ExpectAbsentRoot();
        ExpectBootstrapStart();
        ExpectBootstrapRoot(RootId_);
        ExpectBootstrapMarker(MarkerId_);
        ExpectBootstrapCommit(TTransactionCommitResult{});
        ExpectRootLock(RootId_);
        ExpectInspection(CurrentFormatVersion, /*markerType*/ "map_node");
        EXPECT_CALL(*Transaction_, CreateNode(MasterLockPath_, EObjectType::Document, _))
            .WillOnce([this, result] (const TYPath&, EObjectType, const TCreateNodeOptions& options) {
                EXPECT_EQ(options.Timeout, RpcTimeout_);
                EXPECT_FALSE(options.IgnoreExisting);
                return MakeFuture(result);
            });
    }

    void ExpectBootstrapAbort(const TError& error = {})
    {
        EXPECT_CALL(*Bootstrap_, Abort(_))
            .WillOnce([error] (const TTransactionAbortOptions&) {
                return MakeFuture<void>(error);
            });
    }
};

TEST(TPipelineCreateModeTest, HandlesMissingAndExistingPipelines)
{
    const TString path = "//pipelines/test";

    EXPECT_TRUE(ShouldDeployPipeline(EPipelineCreateMode::Replace, /*pipelineExists*/ false, path)
        .ValueOrThrow());
    EXPECT_TRUE(ShouldDeployPipeline(EPipelineCreateMode::Replace, /*pipelineExists*/ true, path)
        .ValueOrThrow());
    EXPECT_TRUE(ShouldDeployPipeline(EPipelineCreateMode::FailIfExists, /*pipelineExists*/ false, path)
        .ValueOrThrow());
    EXPECT_EQ(
        ShouldDeployPipeline(EPipelineCreateMode::FailIfExists, /*pipelineExists*/ true, path).GetMessage(),
        "YQL pipeline already exists");
    EXPECT_TRUE(ShouldDeployPipeline(EPipelineCreateMode::SkipIfExists, /*pipelineExists*/ false, path)
        .ValueOrThrow());
    EXPECT_FALSE(ShouldDeployPipeline(EPipelineCreateMode::SkipIfExists, /*pipelineExists*/ true, path)
        .ValueOrThrow());
    EXPECT_EQ(
        ShouldDeployPipeline(EPipelineCreateMode::UpdateOnly, /*pipelineExists*/ false, path).GetMessage(),
        "YQL pipeline does not exist");
    EXPECT_TRUE(ShouldDeployPipeline(EPipelineCreateMode::UpdateOnly, /*pipelineExists*/ true, path)
        .ValueOrThrow());
}

TEST_F(TYqlPipelineOwnershipTest, RootValidationRetainsTransactionUntilMarkerReadCompletes)
{
    auto markerReadStarted = NewPromise<void>();
    auto markerRead = NewPromise<TYsonString>();
    ExpectResolvedPath(Transaction_.Get(), RootId_, PipelinePath_);
    ExpectFormatVersion(CurrentFormatVersion);
    EXPECT_CALL(*Transaction_, GetNode(Format("#%v/yql_ytflow&/@type", RootId_), _))
        .WillOnce([markerReadStarted, markerRead] (const TYPath&, const TGetNodeOptions&) {
            markerReadStarted.Set();
            return markerRead.ToFuture();
        });

    auto weakTransaction = MakeWeak(Transaction_);
    auto validation = ValidateYqlPipelineRoot(
        Transaction_,
        RootId_,
        PipelinePath_,
        RpcTimeout_,
        Queue_->GetInvoker());
    ASSERT_TRUE(markerReadStarted.ToFuture().BlockingWait(RpcTimeout_));
    Transaction_.Reset();
    WaitForInvokerBarrier();
    EXPECT_FALSE(weakTransaction.IsExpired());
    EXPECT_FALSE(validation.IsSet());

    markerRead.Set(ConvertToYsonString("map_node"));
    const auto root = validation.BlockingGet()
        .ValueOrThrow();
    EXPECT_EQ(root.FormatVersion, CurrentFormatVersion);
}

TEST_F(TYqlPipelineOwnershipTest, MissingRootIsReportedWhenCreationIsDisabled)
{
    ExpectAbsentRoot();

    const auto root = AcquireAsync(EPipelineCreateMode::UpdateOnly)
        .BlockingGet()
        .ValueOrThrow();
    EXPECT_FALSE(root);
    EXPECT_FALSE(DidYqlPipelineExistBeforeDeployment(root));
}

TEST_F(TYqlPipelineOwnershipTest, LockedLegacyRootCanBeInspectedWithoutUpgradingIt)
{
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectInspection(/*formatVersion*/ std::nullopt, /*markerType*/ "map_node");
    ExpectMasterLock();

    const auto root = AcquireAsync(EPipelineCreateMode::UpdateOnly)
        .BlockingGet()
        .ValueOrThrow();
    ASSERT_TRUE(root);
    EXPECT_TRUE(DidYqlPipelineExistBeforeDeployment(root));
    EXPECT_EQ(root->NodeId, RootId_);
    EXPECT_FALSE(root->FormatVersion);
}

TEST_F(TYqlPipelineOwnershipTest, ExistingYqlPipelineIsLockedBeforeMasterLockIsCreated)
{
    auto readStarted = NewPromise<void>();
    auto read = NewPromise<TYsonString>();

    InSequence sequence;
    EXPECT_CALL(*Client_, GetNode(PipelinePath_ + "/@id", _))
        .WillOnce([readStarted, read] (const TYPath&, const TGetNodeOptions&) {
            readStarted.Set();
            return read.ToFuture();
        });
    ExpectRootLock(RootId_);
    ExpectInspection(CurrentFormatVersion, /*markerType*/ "map_node");
    ExpectMasterLock();

    auto pipelinePath = PipelinePath_;
    auto futureAcquisition = AcquireYqlPipelineMasterLock(
        Client_,
        Transaction_,
        pipelinePath,
        EPipelineCreateMode::Replace,
        RpcTimeout_,
        Queue_->GetInvoker());
    pipelinePath.clear();
    Client_.Reset();
    Transaction_.Reset();

    ASSERT_TRUE(readStarted.ToFuture().BlockingWait(RpcTimeout_));
    WaitForInvokerBarrier();
    EXPECT_FALSE(futureAcquisition.IsSet());

    read.Set(ConvertToYsonString(RootId_));
    EXPECT_TRUE(futureAcquisition.BlockingGet().IsOK());
}

TEST_F(TYqlPipelineOwnershipTest, LegacyYqlPipelineFormatVersionIsInitializedAfterMasterLock)
{
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectInspection(/*formatVersion*/ std::nullopt, /*markerType*/ "map_node");
    ExpectMasterLock();
    ExpectFormatInitialization();

    EXPECT_TRUE(AcquireAndInitializeAsync().BlockingGet().IsOK());
}

TEST_F(TYqlPipelineOwnershipTest, MasterLockFailurePreventsLegacyFormatInitialization)
{
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectInspection(/*formatVersion*/ std::nullopt, /*markerType*/ "map_node");
    ExpectMasterLock(TError(InjectedErrorCode, "Cannot lock pipeline"));

    EXPECT_TRUE(AcquireAndInitializeAsync().BlockingGet().FindMatching(InjectedErrorCode));
}

TEST_F(TYqlPipelineOwnershipTest, LegacyFormatInitializationFailureIsPropagated)
{
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectInspection(/*formatVersion*/ std::nullopt, /*markerType*/ "map_node");
    ExpectMasterLock();
    ExpectFormatInitialization(TError(InjectedErrorCode, "Cannot initialize pipeline format version"));

    EXPECT_TRUE(AcquireAndInitializeAsync().BlockingGet().FindMatching(InjectedErrorCode));
}

TEST_F(TYqlPipelineOwnershipTest, FormatVersionAppearingBeforeMasterLockIsRetained)
{
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectInspection(/*formatVersion*/ std::nullopt, /*markerType*/ "map_node");
    ExpectMasterLock();
    ExpectClientFormatRead(ConvertToYsonString(CurrentFormatVersion));

    EXPECT_TRUE(AcquireAndInitializeAsync().BlockingGet().IsOK());
}

TEST_F(TYqlPipelineOwnershipTest, FutureFormatVersionAppearingBeforeMasterLockIsRejected)
{
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectInspection(/*formatVersion*/ std::nullopt, /*markerType*/ "map_node");
    ExpectMasterLock();
    ExpectClientFormatRead(ConvertToYsonString(CurrentFormatVersion + 1));

    auto error = AcquireAndInitializeAsync().BlockingGet();
    ASSERT_FALSE(error.IsOK());
    EXPECT_EQ(error.Attributes().Get<TYPath>("pipeline_path"), PipelinePath_);
    EXPECT_EQ(error.Attributes().Get<i64>("pipeline_format_version"), CurrentFormatVersion + 1);
    EXPECT_EQ(error.Attributes().Get<i64>("min_supported_pipeline_format_version"), 1);
    EXPECT_EQ(error.Attributes().Get<i64>("supported_pipeline_format_version"), CurrentFormatVersion);
}

TEST_F(TYqlPipelineOwnershipTest, FormatVersionReadFailureAfterMasterLockIsPropagated)
{
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectInspection(/*formatVersion*/ std::nullopt, /*markerType*/ "map_node");
    ExpectMasterLock();
    ExpectClientFormatRead(TError(InjectedErrorCode, "Cannot read format version"));

    EXPECT_TRUE(AcquireAndInitializeAsync().BlockingGet().FindMatching(InjectedErrorCode));
}

struct TRefusedNode
{
    std::optional<i64> FormatVersion;
    std::optional<std::string> MarkerType;
};

class TYqlPipelineOwnershipRefusalTest
    : public TYqlPipelineOwnershipTest
    , public testing::WithParamInterface<TRefusedNode>
{ };

TEST_P(TYqlPipelineOwnershipRefusalTest, DoesNotWriteIntoRefusedRoot)
{
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    const auto& [formatVersion, markerType] = GetParam();
    ExpectInspection(formatVersion, markerType);

    EXPECT_FALSE(Acquire().IsOK());
}

INSTANTIATE_TEST_SUITE_P(
    ObservedNode,
    TYqlPipelineOwnershipRefusalTest,
    testing::Values(
        TRefusedNode{.FormatVersion = std::nullopt, .MarkerType = std::nullopt},
        TRefusedNode{.FormatVersion = CurrentFormatVersion, .MarkerType = std::nullopt},
        TRefusedNode{.FormatVersion = CurrentFormatVersion + 1, .MarkerType = std::nullopt},
        TRefusedNode{.FormatVersion = CurrentFormatVersion + 1, .MarkerType = "map_node"},
        TRefusedNode{.FormatVersion = 0, .MarkerType = "map_node"},
        TRefusedNode{.FormatVersion = -1, .MarkerType = "map_node"},
        TRefusedNode{.FormatVersion = CurrentFormatVersion, .MarkerType = "document"},
        TRefusedNode{.FormatVersion = CurrentFormatVersion, .MarkerType = "link"}));

TEST_F(TYqlPipelineOwnershipTest, RootReplacementBeforeLockIsRejectedWithoutWrites)
{
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(TGuid::Create());

    EXPECT_FALSE(Acquire().IsOK());
}

TEST_F(TYqlPipelineOwnershipTest, RootReadFailureDoesNotBootstrap)
{
    ExpectRootRead(TError(InjectedErrorCode, "Cannot read root"));

    EXPECT_TRUE(Acquire().FindMatching(InjectedErrorCode));
}

TEST_F(TYqlPipelineOwnershipTest, MarkerReadFailureIsNotTreatedAsMissingMarker)
{
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectFormatVersion(CurrentFormatVersion);
    ExpectMarkerRead(TError(InjectedErrorCode, "Cannot inspect ownership marker"));

    EXPECT_TRUE(Acquire().FindMatching(InjectedErrorCode));
}

TEST_F(TYqlPipelineOwnershipTest, RootLockFailurePreventsInspectionAndWrites)
{
    InSequence sequence;
    ExpectExistingRoot();
    EXPECT_CALL(*Transaction_, LockNode(PipelinePath_, ELockMode::Shared, _))
        .WillOnce(testing::Return(MakeFuture<TLockNodeResult>(
            TError(InjectedErrorCode, "Cannot lock root"))));

    EXPECT_TRUE(Acquire().FindMatching(InjectedErrorCode));
}

TEST_F(TYqlPipelineOwnershipTest, AbsentRootAndMarkerAreCommittedTogetherBeforeLongLock)
{
    auto commitStarted = NewPromise<void>();
    auto commit = NewPromise<TTransactionCommitResult>();

    InSequence sequence;
    ExpectAbsentRoot();
    ExpectBootstrapStart();
    ExpectBootstrapRoot(RootId_);
    ExpectBootstrapMarker(MarkerId_);
    EXPECT_CALL(*Bootstrap_, Commit(_))
        .WillOnce([commitStarted, commit] (const TTransactionCommitOptions&) {
            commitStarted.Set();
            return commit.ToFuture();
        });

    auto futureAcquisition = AcquireAsync();
    ASSERT_TRUE(commitStarted.ToFuture().BlockingWait(RpcTimeout_));
    WaitForInvokerBarrier();
    EXPECT_FALSE(futureAcquisition.IsSet());

    ExpectRootLock(RootId_);
    ExpectInspection(CurrentFormatVersion, /*markerType*/ "map_node");
    ExpectMasterLock();
    commit.Set(TTransactionCommitResult{});

    const auto root = futureAcquisition
        .BlockingGet()
        .ValueOrThrow();
    ASSERT_TRUE(root);
    EXPECT_FALSE(DidYqlPipelineExistBeforeDeployment(root));
}

TEST_F(TYqlPipelineOwnershipTest, MarkerCreationFailureAbortsBootstrapAndAllowsFreshRetry)
{
    InSequence sequence;
    ExpectAbsentRoot();
    ExpectBootstrapStart();
    ExpectBootstrapRoot(RootId_);
    ExpectBootstrapMarker(TError(InjectedErrorCode, "Cannot create ownership marker"));
    ExpectBootstrapAbort();

    ASSERT_TRUE(Acquire().FindMatching(InjectedErrorCode));

    ExpectAbsentRoot();
    ExpectBootstrapStart();
    ExpectBootstrapRoot(RootId_);
    ExpectBootstrapMarker(MarkerId_);
    ExpectBootstrapCommit(TTransactionCommitResult{});
    ExpectRootLock(RootId_);
    ExpectInspection(CurrentFormatVersion, /*markerType*/ "map_node");
    ExpectMasterLock();

    EXPECT_TRUE(Acquire().IsOK());
}

TEST_F(TYqlPipelineOwnershipTest, UncertainBootstrapCommitIsPropagatedWithoutLongLock)
{
    auto commitStarted = NewPromise<void>();
    auto commit = NewPromise<TTransactionCommitResult>();
    auto abortStarted = NewPromise<void>();
    auto abort = NewPromise<void>();

    InSequence sequence;
    ExpectAbsentRoot();
    ExpectBootstrapStart();
    ExpectBootstrapRoot(RootId_);
    ExpectBootstrapMarker(MarkerId_);
    EXPECT_CALL(*Bootstrap_, Commit(_))
        .WillOnce([commitStarted, commit] (const TTransactionCommitOptions&) {
            commitStarted.Set();
            return commit.ToFuture();
        });
    EXPECT_CALL(*Bootstrap_, Abort(_))
        .WillOnce([abortStarted, abort] (const TTransactionAbortOptions&) {
            abortStarted.Set();
            return abort.ToFuture();
        });

    auto futureAcquisition = AcquireAsync();
    ASSERT_TRUE(commitStarted.ToFuture().BlockingWait(RpcTimeout_));
    WaitForInvokerBarrier();
    EXPECT_FALSE(futureAcquisition.IsSet());

    commit.Set(TError(InjectedErrorCode, "Commit outcome is unknown"));
    ASSERT_TRUE(abortStarted.ToFuture().BlockingWait(RpcTimeout_));
    WaitForInvokerBarrier();
    EXPECT_FALSE(futureAcquisition.IsSet());

    abort.Set(TError(AbortErrorCode, "Cannot abort bootstrap"));
    const auto& error = futureAcquisition.BlockingGet();
    EXPECT_TRUE(error.FindMatching(InjectedErrorCode));
    EXPECT_FALSE(error.FindMatching(AbortErrorCode));
}

TEST_F(TYqlPipelineOwnershipTest, ConcurrentYqlRootCreationCountsAsExisting)
{
    InSequence sequence;
    ExpectAbsentRoot();
    ExpectBootstrapStart();
    ExpectBootstrapRoot(TError(NYTree::EErrorCode::AlreadyExists, "Root already exists"));
    ExpectBootstrapAbort();
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectInspection(CurrentFormatVersion, /*markerType*/ "map_node");

    auto root = AcquireAsync(EPipelineCreateMode::FailIfExists)
        .BlockingGet()
        .ValueOrThrow();
    EXPECT_TRUE(DidYqlPipelineExistBeforeDeployment(root));
}

TEST_F(TYqlPipelineOwnershipTest, AnExistingYqlPipelineCanBeSkippedWithoutCreatingTheLockDocument)
{
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectInspection(CurrentFormatVersion, /*markerType*/ "map_node");

    auto root = AcquireAsync(EPipelineCreateMode::SkipIfExists)
        .BlockingGet()
        .ValueOrThrow();
    EXPECT_TRUE(DidYqlPipelineExistBeforeDeployment(root));
}

TEST_F(TYqlPipelineOwnershipTest, ConditionalCreateClaimsTheNewRootInTheDeploymentTransaction)
{
    InSequence sequence;
    ExpectConditionalClaim(MasterLockId_);

    auto root = AcquireAsync(EPipelineCreateMode::FailIfExists)
        .BlockingGet()
        .ValueOrThrow();
    ASSERT_TRUE(root);
    EXPECT_FALSE(DidYqlPipelineExistBeforeDeployment(root));
}

TEST_F(TYqlPipelineOwnershipTest, DeploymentThatClaimedTheRootAfterBootstrapCountsAsExisting)
{
    InSequence sequence;
    ExpectConditionalClaim(TError(NYTree::EErrorCode::AlreadyExists, "Master lock already exists"));

    auto root = AcquireAsync(EPipelineCreateMode::SkipIfExists)
        .BlockingGet()
        .ValueOrThrow();
    EXPECT_TRUE(DidYqlPipelineExistBeforeDeployment(root));
}

TEST_F(TYqlPipelineOwnershipTest, ConditionalClaimFailureIsPropagated)
{
    InSequence sequence;
    ExpectConditionalClaim(TError(InjectedErrorCode, "Cannot create master lock"));

    EXPECT_TRUE(AcquireAsync(EPipelineCreateMode::FailIfExists).BlockingGet().FindMatching(InjectedErrorCode));
}

TEST_F(TYqlPipelineOwnershipTest, ConcurrentRootCreationDoesNotAdoptNativePipeline)
{
    InSequence sequence;
    ExpectAbsentRoot();
    ExpectBootstrapStart();
    ExpectBootstrapRoot(TError(NYTree::EErrorCode::AlreadyExists, "Root already exists"));
    ExpectBootstrapAbort();
    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectInspection(CurrentFormatVersion, /*markerType*/ std::nullopt);

    EXPECT_FALSE(Acquire().IsOK());
}

TEST_F(TYqlPipelineOwnershipTest, ConcurrentLegacyYqlRootCreationInitializesFormatAfterMasterLock)
{
    auto abortStarted = NewPromise<void>();
    auto abort = NewPromise<void>();

    InSequence sequence;
    ExpectAbsentRoot();
    ExpectBootstrapStart();
    ExpectBootstrapRoot(TError(NYTree::EErrorCode::AlreadyExists, "Root already exists"));
    EXPECT_CALL(*Bootstrap_, Abort(_))
        .WillOnce([abortStarted, abort] (const TTransactionAbortOptions&) {
            abortStarted.Set();
            return abort.ToFuture();
        });

    auto futureAcquisition = AcquireAndInitializeAsync();
    ASSERT_TRUE(abortStarted.ToFuture().BlockingWait(RpcTimeout_));
    WaitForInvokerBarrier();
    EXPECT_FALSE(futureAcquisition.IsSet());

    ExpectExistingRoot();
    ExpectRootLock(RootId_);
    ExpectInspection(/*formatVersion*/ std::nullopt, /*markerType*/ "map_node");
    ExpectMasterLock();
    ExpectFormatInitialization();
    abort.Set();

    EXPECT_TRUE(futureAcquisition.BlockingGet().IsOK());
}

TEST_F(TYqlPipelineOwnershipTest, MarkerAlreadyExistsDoesNotEnterRootCreationRacePath)
{
    InSequence sequence;
    ExpectAbsentRoot();
    ExpectBootstrapStart();
    ExpectBootstrapRoot(RootId_);
    ExpectBootstrapMarker(TError(NYTree::EErrorCode::AlreadyExists, "Marker already exists"));
    ExpectBootstrapAbort();

    EXPECT_TRUE(Acquire().FindMatching(NYTree::EErrorCode::AlreadyExists));
}

class TYqlPipelineOwnershipAliasTest
    : public TYqlPipelineOwnershipTest
    , public testing::WithParamInterface<TYPath>
{ };

TEST_P(TYqlPipelineOwnershipAliasTest, AliasIsRejectedBeforeInspectionOrWrites)
{
    SetPipelinePath(GetParam());
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_, /*resolvedPath*/ "//pipelines/test");

    EXPECT_FALSE(Acquire().IsOK());
}

INSTANTIATE_TEST_SUITE_P(
    PipelineAlias,
    TYqlPipelineOwnershipAliasTest,
    testing::Values("//pipelines/alias", "//linked-pipelines/test"));

TEST_F(TYqlPipelineOwnershipTest, BootstrapThroughAncestorAliasAbortsBeforeMarkerCreation)
{
    SetPipelinePath("//linked-pipelines/test");
    InSequence sequence;
    ExpectAbsentRoot();
    ExpectBootstrapStart();
    ExpectBootstrapRoot(RootId_, /*resolvedPath*/ "//pipelines/test");
    ExpectBootstrapAbort();

    EXPECT_FALSE(Acquire().IsOK());
}

TEST_F(TYqlPipelineOwnershipTest, EquivalentNonAsciiPathEscapingIsAccepted)
{
    SetPipelinePath("//pipelines/\xc3\xa9");
    InSequence sequence;
    ExpectExistingRoot();
    ExpectRootLock(RootId_, /*resolvedPath*/ "//pipelines/\\xc3\\xa9");
    ExpectInspection(CurrentFormatVersion, /*markerType*/ "map_node");
    ExpectMasterLock();

    EXPECT_TRUE(Acquire().IsOK());
}

TEST_F(TYqlPipelineOwnershipTest, SynchronousBootstrapCreationErrorAbortsBootstrap)
{
    InSequence sequence;
    ExpectAbsentRoot();
    ExpectBootstrapStart();
    EXPECT_CALL(*Bootstrap_, CreateNode(PipelinePath_, EObjectType::MapNode, _))
        .WillOnce([] (const TYPath&, EObjectType, const TCreateNodeOptions&) -> TFuture<TNodeId> {
            THROW_ERROR_EXCEPTION(InjectedErrorCode, "Cannot create root");
        });
    ExpectBootstrapAbort();

    EXPECT_TRUE(Acquire().FindMatching(InjectedErrorCode));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYql::NYtflow::NPrivate
