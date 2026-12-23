#include "full_result_writer.h"
#include "graph_execution_events_actor.h"

#include <contrib/ydb/library/actors/core/actorsystem.h>
#include <contrib/ydb/library/actors/core/executor_pool_basic.h>
#include <contrib/ydb/library/actors/core/scheduler_basic.h>

#include <contrib/ydb/library/actors/testlib/test_runtime.h>

#include <contrib/ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

#include <contrib/ydb/library/yql/dq/common/dq_serialized_batch.h>

#include <contrib/ydb/library/yql/providers/dq/actors/actor_helpers.h>
#include <contrib/ydb/library/yql/providers/dq/actors/events.h>
#include <contrib/ydb/library/yql/providers/dq/actors/result_receiver.h>

#include <library/cpp/testing/unittest/registar.h>

#include <yql/essentials/minikql/mkql_node_serialization.h>

#include <yql/essentials/minikql/computation/mkql_computation_node_pack.h>

#include <yql/essentials/public/issue/protos/issue_id.pb.h>
#include <yql/essentials/public/issue/protos/issue_severity.pb.h>

#include <util/generic/yexception.h>

#include <util/system/event.h>

#include <atomic>

using namespace NActors;
using namespace NYql;
using namespace NYql::NDqs;

namespace {

struct TBlockingPreprocessorState {
    std::atomic<unsigned> Entered{0};
    TManualEvent AllEntered;
    TManualEvent Release;
    TManualEvent MainResponsive;
    TManualEvent AllReplies;
    TManualEvent WritersGone;

    void Block() {
        if (++Entered == 2) {
            AllEntered.Signal();
        }
        Release.WaitI();
    }
};

class TBlockingPreprocessor : public IDqTaskPreprocessor {
public:
    explicit TBlockingPreprocessor(TBlockingPreprocessorState& state)
        : State(state)
    {
    }

    THashMap<TString, TString> GetTaskParams(const THashMap<TString, TString>&, const THashMap<TString, TString>&) override {
        State.Block();
        return {};
    }

    void Finish(bool) override {
        State.Block();
    }

    THolder<IDqFullResultWriter> CreateFullResultWriter() override {
        State.Block();
        return {};
    }

private:
    TBlockingPreprocessorState& State;
};

class TMainPoolProbe : public TActor<TMainPoolProbe> {
public:
    explicit TMainPoolProbe(TBlockingPreprocessorState& state, unsigned expectedReplies = 2)
        : TActor(&TMainPoolProbe::Handler)
        , State(state)
        , ExpectedReplies(expectedReplies)
    {
    }

private:
    TBlockingPreprocessorState& State;
    const unsigned ExpectedReplies;
    unsigned Replies = 0;
    unsigned Gone = 0;

    STRICT_STFUNC(Handler, {
        HFunc(TEvGraphExecutionEvent, OnReply);
        cFunc(TEvents::TEvWakeup::EventType, OnWakeup);
        cFunc(TEvents::TEvGone::EventType, OnGone);
        cFunc(TEvDqFailure::EventType, OnWriterFinished);
    })

    void OnReply(TEvGraphExecutionEvent::TPtr&, const TActorContext&) {
        if (++Replies == ExpectedReplies) {
            State.AllReplies.Signal();
        }
    }

    void OnGone() {
        if (++Gone == 2) {
            State.WritersGone.Signal();
        }
    }

    void OnWriterFinished() {
    }

    void OnWakeup() {
        State.MainResponsive.Signal();
    }
};

THolder<TActorSystemSetup> MakePoolIsolationSetup() {
    auto setup = MakeHolder<TActorSystemSetup>();
    setup->NodeId = 1;
    setup->ExecutorsCount = EExecutorPoolType::TotalCount;
    setup->Executors.Reset(new TAutoPtr<IExecutorPool>[setup->ExecutorsCount]);
    setup->Executors[EExecutorPoolType::Main] = new TBasicExecutorPool(EExecutorPoolType::Main, 1, 10, "main");
    setup->Executors[EExecutorPoolType::GraphEvents] = new TBasicExecutorPool(EExecutorPoolType::GraphEvents, 2, 10, "blocking");
    setup->Executors[EExecutorPoolType::FullResultWriter] = new TBasicExecutorPool(EExecutorPoolType::FullResultWriter, 2, 10, "writers");
    setup->Scheduler = new TBasicSchedulerThread;
    return setup;
}

void CheckBlockingPreprocessorIsolation(NYql::NDqProto::EGraphExecutionEventType eventType) {
    TBlockingPreprocessorState state;
    auto setup = MakePoolIsolationSetup();
    TActorSystem actorSystem(setup);
    actorSystem.Start();

    const auto probe = actorSystem.Register(new TMainPoolProbe(state), TMailboxType::HTSwap, EExecutorPoolType::Main);
    for (unsigned i = 0; i < 2; ++i) {
        std::vector<IDqTaskPreprocessor::TPtr> preprocessors{new TBlockingPreprocessor(state)};
        const auto graph = RegisterGraphExecutionEventsActor(actorSystem, "blocking-pool-test", std::move(preprocessors));
        auto event = MakeHolder<TEvGraphExecutionEvent>();
        event->Record.SetEventType(eventType);
        if (eventType == NYql::NDqProto::START) {
            event->Record.MutableMessage()->PackFrom(NYql::NDqProto::TGraphExecutionEvent::TExecuteGraphDescriptor{});
        } else if (eventType == NYql::NDqProto::FULL_RESULT) {
            event->Record.MutableMessage()->PackFrom(NYql::NDqProto::TGraphExecutionEvent::TFullResultDescriptor{});
        }
        actorSystem.Send(new IEventHandle(graph, probe, event.Release()));
    }

    const bool allBlocked = state.AllEntered.WaitT(TDuration::Seconds(5));
    actorSystem.Send(new IEventHandle(probe, {}, new TEvents::TEvWakeup));
    const bool mainResponsive = state.MainResponsive.WaitT(TDuration::Seconds(5));
    // Release workers before assertions or shutdown, including when registration regresses.
    state.Release.Signal();
    const bool allReplied = state.AllReplies.WaitT(TDuration::Seconds(5));
    actorSystem.Stop();

    UNIT_ASSERT_C(allBlocked, "Both blocking-pool threads must enter the synchronous preprocessor");
    UNIT_ASSERT_C(mainResponsive, "Main pool must process events while the blocking pool is saturated");
    UNIT_ASSERT_C(allReplied, "Graph actors must reply after synchronous calls complete");
}

class TBlockingFullResultWriter : public IDqFullResultWriter {
public:
    TBlockingFullResultWriter(TBlockingPreprocessorState& state, bool blockFinish)
        : State(state)
        , BlockFinish(blockFinish)
    {
    }

    void AddRow(const NUdf::TUnboxedValuePod&) override {
    }

    void Finish() override {
        if (BlockFinish) {
            State.Block();
        }
    }

    void Abort() override {
        if (!BlockFinish) {
            State.Block();
        }
    }

    ui64 GetRowCount() const override {
        return 0;
    }

private:
    TBlockingPreprocessorState& State;
    const bool BlockFinish;
};

void CheckFullResultWriterIsolation(bool blockFinish) {
    TBlockingPreprocessorState state;
    auto setup = MakePoolIsolationSetup();
    TActorSystem actorSystem(setup);
    actorSystem.Start();
    const auto probe = actorSystem.Register(new TMainPoolProbe(state, 3), TMailboxType::HTSwap, EExecutorPoolType::Main);
    TString resultType;
    {
        NKikimr::NMiniKQL::TScopedAlloc alloc(__LOCATION__);
        NKikimr::NMiniKQL::TTypeEnvironment env(alloc);
        resultType = NKikimr::NMiniKQL::SerializeNode(NKikimr::NMiniKQL::TStructType::Create(0, nullptr, env), env);
    }
    for (unsigned i = 0; i < 2; ++i) {
        auto writer = MakeFullResultWriterActor("writer-pool-test", resultType, MakeHolder<TBlockingFullResultWriter>(state, blockFinish), probe);
        const auto writerId = actorSystem.Register(writer.Release(), TMailboxType::HTSwap, EExecutorPoolType::FullResultWriter);
        if (blockFinish) {
            auto event = MakeHolder<TEvFullResultWriterWriteRequest>();
            event->Record.SetFinish(true);
            actorSystem.Send(new IEventHandle(writerId, probe, event.Release()));
        } else {
            actorSystem.Send(new IEventHandle(writerId, probe, new TEvents::TEvPoison));
        }
    }
    const bool allBlocked = state.AllEntered.WaitT(TDuration::Seconds(5));
    const auto graph = RegisterGraphExecutionEventsActor(actorSystem, "independent-graph", {});
    for (auto eventType : {NDqProto::START, NDqProto::SUCCESS, NDqProto::FAIL}) {
        auto event = MakeHolder<TEvGraphExecutionEvent>();
        event->Record.SetEventType(eventType);
        if (eventType == NDqProto::START) {
            event->Record.MutableMessage()->PackFrom(NDqProto::TGraphExecutionEvent::TExecuteGraphDescriptor{});
        }
        actorSystem.Send(new IEventHandle(graph, probe, event.Release()));
    }
    const bool graphResponsive = state.AllReplies.WaitT(TDuration::Seconds(5));
    state.Release.Signal();
    const bool writersGone = state.WritersGone.WaitT(TDuration::Seconds(5));
    actorSystem.Stop();

    UNIT_ASSERT_C(allBlocked, "Full-result writers must saturate their own pool");
    UNIT_ASSERT_C(graphResponsive, "START, SUCCESS and FAIL must complete while the full-result writer pool is saturated");
    UNIT_ASSERT_C(writersGone, "Writers must finish after their synchronous calls are released");
}

struct TWriterCalls {
    int Writes = 0;
    int Finishes = 0;
    int Aborts = 0;
};

class TFailingFullResultWriter final : public IDqFullResultWriter {
public:
    explicit TFailingFullResultWriter(TWriterCalls& calls)
        : Calls(calls)
    { }

    void AddRow(const NUdf::TUnboxedValuePod&) override {
        ++Calls.Writes;
        ythrow yexception() << "full result write failed";
    }

    void Finish() override { ++Calls.Finishes; }
    void Abort() override { ++Calls.Aborts; }
    ui64 GetRowCount() const override { return 0; }

private:
    TWriterCalls& Calls;
};

enum class EGraphResponseOrder
{
    BeforeWriteFailure,
    BetweenFailureAndGone,
    AfterWriterGone,
};

void CheckFullResultWriteFailure(NDqProto::StatusIds::StatusCode graphStatus, EGraphResponseOrder order)
{
    TWriterCalls calls;
    TTestActorRuntimeBase runtime;
    runtime.Initialize();
    const auto executor = runtime.AllocateEdgeActor();
    const auto graph = runtime.AllocateEdgeActor();
    auto take = [&] (TActorId id) {
        return runtime.CaptureMailboxEvents(id.Hint(), id.NodeId());
    };

    TString resultType;
    auto input = MakeHolder<NDq::TEvDqCompute::TEvChannelData>();
    {
        using namespace NKikimr::NMiniKQL;
        TScopedAlloc alloc(__LOCATION__);
        TTypeEnvironment env(alloc);
        auto* type = TDataType::Create(NUdf::TDataType<ui64>::Id, env);
        resultType = SerializeNode(type, env);
        TValuePackerTransport<false> packer(type, EValuePackerVersion::V0, DefaultDatumValidationMode);
        packer.AddItem(NUdf::TUnboxedValuePod(ui64{42}));
        NDq::TDqSerializedBatch batch;
        batch.Proto.SetTransportVersion(NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0);
        batch.Proto.SetChunks(1);
        batch.SetPayload(packer.Finish());
        *input->Record.MutableChannelData()->MutableData() = std::move(batch.Proto);
    }

    auto settings = MakeIntrusive<TDqConfiguration>();
    settings->EnableFullResultWrite = true;
    settings->_AllResultsBytesLimit = 0;
    const auto receiver = runtime.Register(MakeResultReceiver(
        {}, executor, "test", settings, {}, resultType, graph, /*discard*/ false).Release());
    const auto writer = runtime.Register(MakeFullResultWriterActor(
        "test", resultType, MakeHolder<TFailingFullResultWriter>(calls), receiver).Release());
    runtime.Send(receiver, executor, input.Release());
    auto requests = take(graph);
    UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
    UNIT_ASSERT(requests.front()->Get<TEvGraphExecutionEvent>()->Record.GetEventType() == NDqProto::FULL_RESULT);
    NActorsProto::TActorId writerProto;
    ActorIdToProto(writer, &writerProto);
    auto ready = MakeHolder<TEvGraphExecutionEvent>();
    ready->Record.SetEventType(NDqProto::SYNC);
    ready->Record.MutableMessage()->PackFrom(writerProto);
    runtime.Send(receiver, graph, ready.Release());

    // Hold the outstanding write until the receiver is in the desired state.
    auto writes = take(writer);
    UNIT_ASSERT_VALUES_EQUAL(writes.size(), 1);

    const bool timedOut = graphStatus == NDqProto::StatusIds::LIMIT_EXCEEDED;
    const bool responseFirst = order == EGraphResponseOrder::BeforeWriteFailure;
    const bool withWarning = order == EGraphResponseOrder::BetweenFailureAndGone;
    auto sendGraphResponse = [&] {
        auto response = MakeHolder<TEvQueryResponse>();
        response->Record.SetStatusCode(graphStatus);
        response->Record.SetTimeout(timedOut);
        if (withWarning) {
            auto* warning = response->Record.AddIssues();
            warning->set_message("graph warning");
            warning->set_severity(TSeverityIds::S_WARNING);
        }
        runtime.Send(receiver, executor, response.Release());
        auto wakeup = take(receiver);
        UNIT_ASSERT_VALUES_EQUAL(wakeup.size(), 1);
        UNIT_ASSERT(wakeup.front()->Sender == receiver && wakeup.front()->GetTypeRewrite() == TEvents::TEvGone::EventType);
        runtime.Send(wakeup.front());
    };

    if (responseFirst) {
        sendGraphResponse();
        UNIT_ASSERT(take(executor).empty());
        UNIT_ASSERT(take(writer).empty());
    }

    runtime.Send(writes.front());
    auto events = take(receiver);
    UNIT_ASSERT_VALUES_EQUAL(events.size(), 2);
    UNIT_ASSERT(events.front()->GetTypeRewrite() == TEvDqFailure::EventType);
    UNIT_ASSERT(events.back()->GetTypeRewrite() == TEvents::TEvGone::EventType);
    runtime.Send(events.front());

    auto checkWriterError = [] (const auto& issue) {
        UNIT_ASSERT_VALUES_EQUAL(issue.severity(), static_cast<ui32>(TSeverityIds::S_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(issue.issue_code(), static_cast<ui32>(TIssuesIds::DQ_GATEWAY_NEED_FALLBACK_ERROR));
        UNIT_ASSERT_STRING_CONTAINS(issue.message(), "full result write failed");
    };

    if (!responseFirst) {
        // The executor has already replied and will ignore the forwarded failure.
        auto failures = take(executor);
        UNIT_ASSERT_VALUES_EQUAL(failures.size(), 1);
        const auto& failure = failures.front()->Get<TEvDqFailure>()->Record;
        UNIT_ASSERT_VALUES_EQUAL(failure.IssuesSize(), 1);
        checkWriterError(failure.GetIssues(0));
    }

    if (order == EGraphResponseOrder::BetweenFailureAndGone) {
        sendGraphResponse();
        UNIT_ASSERT(take(executor).empty());
    }

    runtime.Send(events.back());
    if (order == EGraphResponseOrder::AfterWriterGone) {
        sendGraphResponse();
    }

    auto replies = take(executor);
    UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
    const auto& result = replies.front()->Get<TEvQueryResponse>()->Record;
    UNIT_ASSERT_VALUES_EQUAL(result.GetTimeout(), timedOut);
    const auto expectedStatus = responseFirst || timedOut ? graphStatus : NDqProto::StatusIds::UNSUPPORTED;
    UNIT_ASSERT(result.GetStatusCode() == expectedStatus);
    if (responseFirst || !timedOut) {
        UNIT_ASSERT_VALUES_EQUAL(result.IssuesSize(), withWarning ? 2 : 1);
        if (withWarning) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetIssues(0).message(), "graph warning");
            UNIT_ASSERT_VALUES_EQUAL(result.GetIssues(0).severity(), static_cast<ui32>(TSeverityIds::S_WARNING));
        }
        checkWriterError(result.GetIssues(result.IssuesSize() - 1));
    }

    UNIT_ASSERT_VALUES_EQUAL(calls.Writes, 1);
    UNIT_ASSERT_VALUES_EQUAL(calls.Aborts, 1);
    UNIT_ASSERT_VALUES_EQUAL(calls.Finishes, 0);
}

} // namespace

Y_UNIT_TEST_SUITE(FullResultWriterShutdown) {
    Y_UNIT_TEST(WriteFailureBeforeGraphTimeout) {
        CheckFullResultWriteFailure(NDqProto::StatusIds::LIMIT_EXCEEDED, EGraphResponseOrder::AfterWriterGone);
    }

    Y_UNIT_TEST(GraphTimeoutBeforeWriteFailure) {
        CheckFullResultWriteFailure(NDqProto::StatusIds::LIMIT_EXCEEDED, EGraphResponseOrder::BeforeWriteFailure);
    }

    Y_UNIT_TEST(WriteFailureBeforeGraphSuccess) {
        CheckFullResultWriteFailure(NDqProto::StatusIds::SUCCESS, EGraphResponseOrder::AfterWriterGone);
    }

    Y_UNIT_TEST(GraphSuccessBetweenWriteFailureAndGone) {
        CheckFullResultWriteFailure(NDqProto::StatusIds::SUCCESS, EGraphResponseOrder::BetweenFailureAndGone);
    }

    Y_UNIT_TEST(GraphSuccessBeforeWriteFailure) {
        CheckFullResultWriteFailure(NDqProto::StatusIds::SUCCESS, EGraphResponseOrder::BeforeWriteFailure);
    }
}

Y_UNIT_TEST_SUITE(GraphExecutionPool) {
    Y_UNIT_TEST(BlockingWriterFinishDoesNotStarveGraphEvents) {
        CheckFullResultWriterIsolation(true);
    }

    Y_UNIT_TEST(BlockingWriterAbortDoesNotStarveGraphEvents) {
        CheckFullResultWriterIsolation(false);
    }

    Y_UNIT_TEST(BlockingStartDoesNotStarveMainPool) {
        CheckBlockingPreprocessorIsolation(NYql::NDqProto::START);
    }

    Y_UNIT_TEST(BlockingCommitDoesNotStarveMainPool) {
        CheckBlockingPreprocessorIsolation(NYql::NDqProto::SUCCESS);
    }

    Y_UNIT_TEST(BlockingAbortDoesNotStarveMainPool) {
        CheckBlockingPreprocessorIsolation(NYql::NDqProto::FAIL);
    }

    Y_UNIT_TEST(BlockingFullResultPreparationDoesNotStarveMainPool) {
        CheckBlockingPreprocessorIsolation(NYql::NDqProto::FULL_RESULT);
    }
}
