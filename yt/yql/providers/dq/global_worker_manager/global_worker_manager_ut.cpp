#include "global_worker_manager.h"

#include "literal_requests_hard_reserve.h"

#include <yt/yql/providers/dq/actors/dynamic_nameserver.h>

#include <yt/yql/providers/dq/actors/events/events.h>

#include <yt/yql/providers/dq/actors/yt/yt_wrapper.h>

#include <yt/yql/providers/dq/common/attrs/attrs.h>

#include <yt/yql/providers/dq/task_runner_actor/task_runner_actor.h>

#include <yt/yql/providers/dq/testlib/test_coordination_helper.h>

#include <yt/cpp/mapreduce/interface/fluent.h>

#include <contrib/ydb/library/actors/core/hfunc.h>

#include <contrib/ydb/library/actors/interconnect/interconnect.h>

#include <contrib/ydb/library/actors/testlib/test_runtime.h>

#include <contrib/ydb/library/yql/dq/comp_nodes/yql_common_dq_factory.h>

#include <contrib/ydb/library/yql/dq/transform/yql_common_dq_transform.h>

#include <contrib/ydb/library/yql/providers/dq/actors/execution_helpers.h>
#include <contrib/ydb/library/yql/providers/dq/actors/resource_allocator.h>

#include <contrib/ydb/library/yql/providers/dq/common/yql_dq_common.h>

#include <contrib/ydb/library/yql/providers/dq/task_runner/tasks_runner_local.h>

#include <contrib/ydb/library/yql/providers/dq/worker_manager/local_worker_manager.h>

#include <contrib/ydb/library/yql/providers/dq/worker_manager/interface/events.h>

#include <library/cpp/testing/unittest/registar.h>

#include <library/cpp/yson/node/node_io.h>

#include <yql/essentials/core/dq_integration/transform/yql_dq_task_transform.h>

#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>

#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>

#include <yql/essentials/providers/common/comp_nodes/yql_factory.h>

#include <yql/essentials/providers/common/metrics/metrics_registry.h>

#include <yql/essentials/utils/log/log.h>

#include <yql/essentials/utils/log/proto/logger_config.pb.h>

#include <util/datetime/base.h>
#include <util/folder/tempdir.h>

#include <util/generic/map.h>

#include <util/stream/file.h>

#include <util/system/tempfile.h>

using namespace NYql;
using namespace NActors;
using namespace NProto;
using namespace NDqs;

namespace {

using TWarmupGroups = TMap<std::pair<TString, TString>, THashSet<TString>>;

template <typename TGroups>
void AssertWarmupGroups(const TGroups& groups, const TWarmupGroups& expected) {
    UNIT_ASSERT_VALUES_EQUAL(groups.size(), expected.size());
    THashSet<std::pair<TString, TString>> locations;
    for (const auto& group : groups) {
        const auto location = std::make_pair(group.GetUploadClusterAddress(), group.GetUploadPrefix());
        UNIT_ASSERT(locations.insert(location).second);
        const auto it = expected.find(location);
        UNIT_ASSERT(it != expected.end());
        UNIT_ASSERT_VALUES_EQUAL(group.GetFiles().size(), it->second.size());
        THashSet<TString> ids;
        for (const auto& file : group.GetFiles()) {
            UNIT_ASSERT(ids.insert(file.GetObjectId()).second);
            UNIT_ASSERT(it->second.contains(file.GetObjectId()));
            UNIT_ASSERT(file.GetLocalPath().empty());
        }
    }
}

void InitTestLogger() {
    NYql::NProto::TLoggingConfig loggerConfig;
    loggerConfig.set_allcomponentslevel(NYql::NProto::TLoggingConfig_ELevel_DEBUG);
    NYql::NLog::InitLogger(loggerConfig, false);
}

NProto::TDqConfig::TScheduler MakeRunningLimiterConfig() {
    NProto::TDqConfig::TScheduler config;
    config.SetLimitRunningTasksPerUserPercent(50);
    return config;
}

TResourceManagerOptions MakeTargetCapacityOption(ui32 maxJobs, i32 workerCapacity = 1) {
    TResourceManagerOptions options;
    options.YtBackend.SetMaxJobs(maxJobs);
    options.YtBackend.SetWorkerCapacity(workerCapacity);
    return options;
}

TIntrusivePtr<TTableNameserverSetup> MakeNameserverTable(const TTestActorRuntimeBase& runtime) {
    auto nameserverTable = MakeIntrusive<TTableNameserverSetup>();
    for (ui32 index = 0; index < runtime.GetNodeCount(); ++index) {
        const auto nodeId = runtime.GetNodeId(index);
        nameserverTable->StaticNodeTable[nodeId] = std::make_pair(ToString(nodeId), nodeId);
    }
    return nameserverTable;
}

class TProbeLock: public TActor<TProbeLock> {
public:
    explicit TProbeLock(TIntrusivePtr<TLockProbe> probe)
        : TActor(&TProbeLock::Main)
        , Probe_(std::move(probe))
    {
    }

    STATEFN(Main) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvBecomeFollower, OnBecomeFollower);
            cFunc(TEvents::TEvPoison::EventType, OnPoison);
        }
    }

    void OnBecomeFollower(TEvBecomeFollower::TPtr& ev, const TActorContext& ctx) {
        Y_UNUSED(ev);
        Y_UNUSED(ctx);
        ++Probe_->BecomeFollowerCount;
    }

    void OnPoison() {
        ++Probe_->PoisonCount;
        PassAway();
    }

    TIntrusivePtr<TLockProbe> Probe_;
};

class TMockLock: public TActor<TMockLock> {
public:
    TMockLock()
        : TActor(&TMockLock::Main)
    {
    }

    STATEFN(Main) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }
};

class TWarmupUploadLock: public TActor<TWarmupUploadLock> {
public:
    TWarmupUploadLock()
        : TActor(&TWarmupUploadLock::Main)
    {
    }

    TAutoPtr<IEventHandle> AfterRegister(const TActorId& self, const TActorId& parent) override {
        return new IEventHandle(parent, self, new TEvBecomeLeader(1, "upload-lock", "{}"));
    }

    STATEFN(Main) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }
};

class TWarmupUploadCoordinator: public TTestCoordinationHelper {
public:
    TWarmupUploadCoordinator(ui32 nodeId, THashMap<TString, TActorId> wrappers)
        : TTestCoordinationHelper(nodeId)
        , Wrappers(std::move(wrappers))
    {
    }

    TActorId GetWrapper(NActors::TActorSystem*, const TString& proxy,
                       const TString&, const TString&, const TString& = {}) override {
        return Wrappers.at(proxy);
    }

    IActor* CreateLockOnCluster(TActorId, const TString&, const TString&, bool) override {
        return new TWarmupUploadLock();
    }

private:
    const THashMap<TString, TActorId> Wrappers;
};

struct TWorkerManagerProbeState: public TThrRefBase {
    ui32 PoisonCount = 0;
    bool SawAllocateRequest = false;
};

class TWorkerManagerProbe: public TActor<TWorkerManagerProbe> {
public:
    explicit TWorkerManagerProbe(TIntrusivePtr<TWorkerManagerProbeState> state)
        : TActor(&TWorkerManagerProbe::Main)
        , State_(std::move(state))
    {
    }

    STATEFN(Main) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TEvPoison::EventType, OnPoison);
            cFunc(TEvAllocateWorkersRequest::EventType, OnAllocate);
        }
    }

    void OnPoison() {
        ++State_->PoisonCount;
    }

    void OnAllocate()
    {
        State_->SawAllocateRequest = true;
    }

private:
    TIntrusivePtr<TWorkerManagerProbeState> State_;
};

// Captures TEvAllocateWorkersRequest forwarded to a simulated leader node and relays it
// to an edge actor so a test can assert the forward actually happened.
// `target` is filled in after the runtime is Initialize()-d (edge actors can only be
// allocated post-Initialize, while this probe must be registered pre-Initialize at a
// well-known ActorId) but before any request is sent, so no synchronization is needed.
class TForwardCapture: public TActor<TForwardCapture> {
public:
    explicit TForwardCapture(std::shared_ptr<TActorId> target)
        : TActor(&TForwardCapture::Main)
        , Target_(std::move(target))
    {
    }

    STATEFN(Main) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvAllocateWorkersRequest, OnRequest);
        }
    }

private:
    void OnRequest(TEvAllocateWorkersRequest::TPtr& ev, const TActorContext& ctx) {
        ctx.Send(*Target_, ev->Release().Release());
    }

    std::shared_ptr<TActorId> Target_;
};

}

class TGlobalWorkerManagerTest: public TTestBase {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerTest);
    UNIT_TEST(TestTasksAllocation1)
    UNIT_TEST(TestTasksAllocation2)
    UNIT_TEST(TestTasksAllocation3)
    UNIT_TEST(TestTasksAllocation4)
    UNIT_TEST(TestTasksAllocation5)
    UNIT_TEST(RejectsNegativeWorkerCapacity)
    UNIT_TEST(RejectsTargetCapacityOverflow)
    UNIT_TEST(ReportsLeaderBeforeReadiness)
    UNIT_TEST(CalculatesTargetCapacityInSlots)
    UNIT_TEST_SUITE_END();

    void SetUp() override {
        SetUp(true);
    }

    void SetUp(bool useRealThreads) {
        Initialize(GetTargetCapacity(), GetSchedulerConfig(), useRealThreads);
    }

    void Initialize(TMaybe<size_t> targetCapacity, const NProto::TDqConfig::TScheduler& config = {}, bool useRealThreads = true) {
        InitTestLogger();
        UseDirectGwmActorId_ = !useRealThreads;

        // Service node: 0
        // Worker nodes: 1..nodesNumber
        const ui32 nodesNumber = 7;
        ActorRuntime_.Reset(new NActors::TTestActorRuntimeBase(nodesNumber, useRealThreads));

        // Name server.
        const auto nameserverTable = MakeNameserverTable(*ActorRuntime_);
        ActorRuntime_->AddLocalService(GetNameserviceActorId(),
            TActorSetupCmd(NYql::NDqs::CreateDynamicNameserver(nameserverTable), TMailboxType::Simple, 0));

        // GWM
        const auto uploadResourcesOptions = GetResourceUploaderOptions();
        const TIntrusivePtr<TTestCoordinationHelper> coordinator = new TTestCoordinationHelper(NodeId());
        Sensors_ = MakeIntrusive<TSensorsGroup>();
        const auto gwmActor = CreateGlobalWorkerManager(
            coordinator,
            uploadResourcesOptions,
            CreateMetricsRegistry(Sensors_),
            config,
            TDuration::MilliSeconds(100),
            {},
            {.TargetCapacity = targetCapacity});
        ActorRuntime_->AddLocalService(MakeWorkerManagerActorID(NodeId()),
            TActorSetupCmd{gwmActor, TMailboxType::Simple, 0});

        // Local WM.
        FunctionRegistry_ = CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
        auto dqCompFactory = NKikimr::NMiniKQL::GetCompositeWithBuiltinFactory({
            NYql::GetCommonDqFactory(),
            NKikimr::NMiniKQL::GetYqlFactory()
        });

        auto dqTaskTransformFactory = NYql::CreateCompositeTaskTransformFactory({
            NYql::CreateCommonDqTaskTransformFactory()
        });

        auto patternCache = std::make_shared<NKikimr::NMiniKQL::TComputationPatternLRUCache>(NKikimr::NMiniKQL::TComputationPatternLRUCache::Config(200_MB, 200_MB));

        auto factory = NTaskRunnerProxy::CreateFactory(FunctionRegistry_.Get(), dqCompFactory, dqTaskTransformFactory, patternCache, true);
        for (ui32 i = 1; i < nodesNumber; i++) {
            NYql::NDqs::TLocalWorkerManagerOptions lwmOptions;
            lwmOptions.TaskRunnerInvokerFactory = new NDqs::TTaskRunnerInvokerFactory();
            lwmOptions.TaskRunnerActorFactory = NYql::NDq::NTaskRunnerActor::CreateTaskRunnerActorFactory(
                lwmOptions.Factory, lwmOptions.TaskRunnerInvokerFactory);
            lwmOptions.FunctionRegistry = FunctionRegistry_.Get();
            lwmOptions.Factory = factory;
            auto localWM = CreateLocalWorkerManager(lwmOptions);
            ActorRuntime_->AddLocalService(MakeWorkerManagerActorID(NodeId(i)),
                TActorSetupCmd{localWM, TMailboxType::Simple, 0}, i);
            ActorRuntime_->AddLocalService(GetNameserviceActorId(),
                TActorSetupCmd(NYql::NDqs::CreateDynamicNameserver(nameserverTable), TMailboxType::Simple, 0), i);
        }

        ActorRuntime_->Initialize();
        if (!useRealThreads) {
            ActorRuntime_->UpdateCurrentTime(TInstant::Seconds(1));
        }

        for (ui32 i = 1; i < nodesNumber; i++) {
            ActorRuntime_->GetLogSettings(i)->Append(
                NKikimrServices::EServiceKikimr_MIN,
                NKikimrServices::EServiceKikimr_MAX,
                NKikimrServices::EServiceKikimr_Name
            );
            TString explanation;
            auto err = ActorRuntime_->GetLogSettings(i)->SetLevel(NActors::NLog::PRI_EMERG, NKikimrServices::KQP_COMPUTE, explanation); //do not care about CA errors in this test"
            Y_ABORT_IF(err);
        }

        NActors::TDispatchOptions options;
        options.FinalEvents.emplace_back(NActors::TEvents::TSystem::Bootstrap, nodesNumber);
        ActorRuntime_->DispatchEvents(options);

        auto attributes = NYT::BuildYsonNodeFluently()
            .BeginMap()
            .Item(NCommonAttrs::ACTOR_NODEID_ATTR).Value(NodeId())
            .Item(NCommonAttrs::HOSTNAME_ATTR).Value("localhost")
            .Item(NCommonAttrs::GRPCPORT_ATTR).Value("1")
            .Item(NCommonAttrs::UPLOAD_EXECUTABLE_ATTR).Value("true")
            .EndMap();

        // Init GWM.
        auto leaderEv = MakeHolder<TEvBecomeLeader>(1, "1", NYT::NodeToYsonString(attributes));
        const auto dummyActor = ActorRuntime_->AllocateEdgeActor();
        ActorRuntime_->Send(new IEventHandle(MakeWorkerManagerActorID(NodeId()), dummyActor,  leaderEv.Release()));

        auto statusEv = MakeHolder<TEvClusterStatus>();
        const auto statusSender = ActorRuntime_->AllocateEdgeActor();
        ActorRuntime_->Send(new IEventHandle(MakeWorkerManagerActorID(NodeId()), statusSender, statusEv.Release()));
        auto resp = ActorRuntime_->GrabEdgeEvent<TEvClusterStatusResponse>(statusSender);
    }

    void TearDown() override {
        ActorRuntime_.Reset();
    }

    void ReportsLeaderBeforeReadiness() {
        const auto sender = ActorRuntime_->AllocateEdgeActor();
        ActorRuntime_->Send(new IEventHandle(MakeWorkerManagerActorID(NodeId()), sender, new TEvClusterStatus()));
        const auto response = ActorRuntime_->GrabEdgeEvent<TEvClusterStatusResponse>(sender);
        const auto& status = response->Get()->Record.GetResponse();
        UNIT_ASSERT_VALUES_EQUAL(status.ServiceNodeSize(), 1);
        const auto& leader = status.GetServiceNode(0);
        UNIT_ASSERT_VALUES_EQUAL(leader.GetGuid(), "0-0-0-0");
        UNIT_ASSERT_VALUES_EQUAL(leader.GetNodeId(), NodeId());
        UNIT_ASSERT_VALUES_EQUAL(leader.GetAddress(), "::1");
        UNIT_ASSERT_VALUES_EQUAL(leader.GetRevision(), status.GetRevision());
        UNIT_ASSERT_VALUES_EQUAL(leader.FileSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(leader.GetFile(0), status.GetRevision());
    }

    void TestTasksAllocation1() {
        TVector<TVector<TString>> filesPerNode = {
            {"file0", "file11"},
            {"file0", "file22"},
            {"file0", "file33", "file333"},
            {"file0", "file44"},
            {"file0", "file55", "file555"},
            {"file0", "file66", "file6"}
        };

        TVector<TVector<TString>> filesPerTask = {
            {"file333"} // Expect mapping on node 3.
        };

        TVector<ui32> expectedTasksMapping = {3};

        CheckTasksAllocation(filesPerNode, filesPerTask, expectedTasksMapping);
    }

    void TestTasksAllocation2() {
        TVector<TVector<TString>> filesPerNode = {
            {"file0", "file11"},
            {"file0", "file22"},
            {"file0", "file33", "file333"},
            {"file0", "file44"},
            {"file0", "file55", "file555"},
            {"file0", "file66", "file6"}
        };

        TVector<TVector<TString>> filesPerTask = {
            {"file55", "file0"}, // Expect mapping on node 5.
            {"file0", "file11"} // Expect mapping on node 1.
        };

        TVector<ui32> expectedTasksMapping = {5, 1};

        CheckTasksAllocation(filesPerNode, filesPerTask, expectedTasksMapping);
    }

    void TestTasksAllocation3() {
        TVector<TVector<TString>> filesPerNode = {
            {"file0", "file11"},
            {"file0", "file22"},
            {"file0", "file33", "file333"},
            {"file0", "file44"},
            {"file0", "file55", "file555"},
            {"file0", "file66", "file6"}
        };

        TVector<TVector<TString>> filesPerTask = {
            {"file0", "file11"}, // Expect mapping on node 1.
            {"file55", "file0"}, // Expect mapping on node 5.
            {"file44", "file0"} // Expect mapping on node 4.
        };

        TVector<ui32> expectedTasksMapping = {1, 5, 4};

        CheckTasksAllocation(filesPerNode, filesPerTask, expectedTasksMapping);
    }

    void TestTasksAllocation4() {
        TVector<TVector<TString>> filesPerNode = {
            {"file0", "file11"},
            {"file0", "file22"},
            {"file0", "file33", "file333"},
            {"file0", "file44"},
            {"file0", "file55", "file555"},
            {"file0", "file66", "file6"}
        };

        TVector<TVector<TString>> filesPerTask = {
            {"file11"}, // Expect mapping on node 1.
            {"file0", "file333", "file33"}, // Expect mapping on node 3.
            {"file0", "file22"}, // Expect mapping on node 2.
            {"file0", "file555"} // Expect mapping on node 5.
        };

        TVector<ui32> expectedTasksMapping = {1, 3, 2, 5};

        CheckTasksAllocation(filesPerNode, filesPerTask, expectedTasksMapping);
    }

    void TestTasksAllocation5() {
        TVector<TVector<TString>> filesPerNode = {
            {"file0", "file11"},
            {"file0", "file22"},
            {"file0", "file33", "file333"},
            {"file0", "file44"},
            {"file0", "file55", "file555"},
            {"file0", "file66", "file5"}
        };

        TVector<TVector<TString>> filesPerTask = {
            {"file0", "file5", "file66"}, // Expect mapping on node 6.
            {"file0", "file333"}, // Expect mapping on node 3.
            {"file0", "file11"}, // Expect mapping on node 1.
            {"file0", "file44"}, // Expect mapping on node 4.
            {"file0", "file55", "file555"} // Expect mapping on node 5.
        };

        TVector<ui32> expectedTasksMapping = {6, 3, 1, 4, 5};

        CheckTasksAllocation(filesPerNode, filesPerTask, expectedTasksMapping);
    }

    void RejectsNegativeWorkerCapacity() {
        auto option = MakeTargetCapacityOption(1U, -1);
        option.YtBackend.SetClusterName("bad-cluster");
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            ComputeTargetCapacity({option}),
            yexception,
            "Negative DQ worker capacity -1 configured for cluster bad-cluster");
    }

    void RejectsTargetCapacityOverflow() {
        auto option = MakeTargetCapacityOption(Max<ui32>(), Max<i32>());
        option.YtBackend.SetClusterName("overflow-cluster");
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            ComputeTargetCapacity({option, option, option}),
            yexception,
            "DQ target capacity overflow while adding cluster overflow-cluster");
    }

    void CalculatesTargetCapacityInSlots()
    {
        UNIT_ASSERT_VALUES_EQUAL(ComputeTargetCapacity({}), 0);
        UNIT_ASSERT_VALUES_EQUAL(ComputeTargetCapacity({
            MakeTargetCapacityOption(4U, 2),
            MakeTargetCapacityOption(3U, 0),
        }), 11);
    }

    void CheckTasksAllocation(
        const TVector<TVector<TString>>& filesPerNode,
        const TVector<TVector<TString>>& filesPerTask,
        const TVector<ui32>& expectedTasksMapping
    ) {
        Y_ASSERT(expectedTasksMapping.size() == filesPerTask.size());
        Y_ASSERT(filesPerTask.size() <= filesPerNode.size());

        SetupWorkerNodes(filesPerNode);

        const auto execActor = ActorRuntime_->AllocateEdgeActor();
        const auto allocatorActor = RegisterResourceAllocator(filesPerTask.size(), execActor);

        auto allocateRequest = MakeAllocationRequest(filesPerTask);

        ActorRuntime_->Send(new IEventHandle(
            GetGwmActorId(),
            allocatorActor,
            allocateRequest.Release()));

        auto resp = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(execActor);

        auto allocatedWorkers = resp->Get()->Record.GetWorkers();

        UNIT_ASSERT_VALUES_EQUAL(filesPerTask.size(), allocatedWorkers.WorkerSize());
        for (ui32 task = 0; task < expectedTasksMapping.size(); ++task) {
            ui32 expectedNode = expectedTasksMapping[task];
            UNIT_ASSERT_VALUES_EQUAL(NodeId(expectedNode), allocatedWorkers.worker(task).GetNodeId());
        }
    }

    TActorId RegisterResourceAllocator(ui32 workersCount, const TActorId& execActor) const {
        TIntrusivePtr<NMonitoring::TDynamicCounters> counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto gwmActor = MakeWorkerManagerActorID(NodeId());
        TVector<NYql::NDqProto::TDqTask> tasks(workersCount);
        auto allocator = CreateResourceAllocator(gwmActor, execActor, execActor, workersCount, "TraceId", new TDqConfiguration(), counters, tasks);
        const auto allocatorId = ActorRuntime_->Register(allocator);
        return allocatorId;
    }

    void SetupWorkerNodes(const TVector<TVector<TString>>& filesOnNodes) const {
        ui32 nodeId = 1;
        for (const auto& nodeFiles : filesOnNodes) {
            RegisterNodeInGwm(NodeId(nodeId++), nodeFiles);
        }
    }

    THolder<TEvAllocateWorkersRequest> MakeAllocationRequest(
        const TVector<TVector<TString>>& filesPerTask,
        const TString& traceId = "TraceId",
        const TString& user = "Username") const
    {
        auto allocateRequest = MakeHolder<TEvAllocateWorkersRequest>(filesPerTask.size(), user);
        allocateRequest->Record.SetTraceId(traceId);
        allocateRequest->Record.SetCreateComputeActor(true);
        THashSet<TString> allFiles;

        for (const auto& tf : filesPerTask) {
            *allocateRequest->Record.AddTask() = NYql::NDqProto::TDqTask{};
            Yql::DqsProto::TWorkerFilter taskFiles;
            for (const auto& f : tf) {
                Yql::DqsProto::TFile file;
                file.SetObjectId(f + "_id");
                file.SetLocalPath(ResourceFile_.Name());
                *taskFiles.AddFile() = file;
                allFiles.emplace(f);
            }
            *allocateRequest->Record.AddWorkerFilterPerTask() = taskFiles;
        }

        for (const auto& f : allFiles) {
            Yql::DqsProto::TFile file;
            file.SetObjectId(f + "_id");
            file.SetLocalPath(ResourceFile_.Name());
            *allocateRequest->Record.AddFiles() = file;
        }

        return allocateRequest;
    }

    void UseManualGwmTicks() const {
        ActorRuntime_->SetScheduledEventsSelectorFunc(NActors::TTestActorRuntimeBase::DroppingScheduledEventsSelector);
    }

    TActorId GetGwmActorId() const {
        if (!UseDirectGwmActorId_) {
            return MakeWorkerManagerActorID(NodeId());
        }

        const auto gwmActorId =
            ActorRuntime_->GetLocalServiceId(MakeWorkerManagerActorID(NodeId()));
        Y_ABORT_UNLESS(gwmActorId);
        return gwmActorId;
    }

    void RunGwmTick() const {
        ActorRuntime_->Send(new IEventHandle(
            GetGwmActorId(),
            TActorId(),
            new TEvTick()));
    }

    std::pair<TActorId, TEvAllocateWorkersResponse::TPtr> AllocateWorkers(
        THolder<TEvAllocateWorkersRequest> request) const
    {
        const auto sender = ActorRuntime_->AllocateEdgeActor();
        ActorRuntime_->Send(new IEventHandle(GetGwmActorId(), sender, request.Release()));
        RunGwmTick();
        auto response = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender);
        UNIT_ASSERT(response->Get()->Record.HasNodes());
        return {sender, response};
    }

    TActorId SendAllocationRequest(THolder<TEvAllocateWorkersRequest> request, ui64 timeoutMs) const
    {
        const auto sender = ActorRuntime_->AllocateEdgeActor();
        request->Record.SetAllocationTimeoutMs(timeoutMs);
        ActorRuntime_->Send(new IEventHandle(GetGwmActorId(), sender, request.Release()));
        return sender;
    }

    void CheckNoCapacityShortage(
        THolder<TEvAllocateWorkersRequest> request,
        ui64 timeoutMs,
        TDuration waitTime) const
    {
        SendAllocationRequest(std::move(request), timeoutMs);
        RunGwmTick();
        ActorRuntime_->AdvanceCurrentTime(waitTime);
        RunGwmTick();
        AssertWaitInfo("NotAllocatedUnclassified", 0);
    }

    void CheckCapacityShortage(THolder<TEvAllocateWorkersRequest> request, ui64 timeoutMs, ui64 elapsedMs) const
    {
        UNIT_ASSERT(timeoutMs > 0 && elapsedMs >= timeoutMs);
        const auto sender = SendAllocationRequest(std::move(request), timeoutMs);
        RunGwmTick();
        AssertWaitInfo("NotAllocatedNoFreeCapacity", 0);
        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(timeoutMs - 1));
        RunGwmTick();
        AssertWaitInfo("NotAllocatedNoFreeCapacity", timeoutMs - 1);
        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(elapsedMs - timeoutMs + 1));
        RunGwmTick();
        AssertAllocationTimeout(sender);
    }

    THolder<TEvAllocateWorkersRequest> MakeClusterAllocationRequest(
        const TString& clusterName,
        const TVector<TString>& files = {}) const
    {
        auto request = MakeAllocationRequest({files});
        if (!clusterName.empty()) {
            request->Record.MutableWorkerFilterPerTask(0)->SetClusterName(clusterName);
        }
        return request;
    }

    void Free(const TActorId& sender, ui64 resourceId) const
    {
        ActorRuntime_->Send(new IEventHandle(
            GetGwmActorId(), sender, new TEvFreeWorkersNotify(resourceId)));
    }

    Yql::DqsProto::ClusterStatusResponse GetClusterStatus(TDuration timeout = TDuration::Max()) const
    {
        const auto statusSender = ActorRuntime_->AllocateEdgeActor();
        ActorRuntime_->Send(new IEventHandle(
            GetGwmActorId(),
            statusSender,
            new TEvClusterStatus()));
        const auto status = ActorRuntime_->GrabEdgeEvent<TEvClusterStatusResponse>(statusSender, timeout);
        return status->Get()->Record.GetResponse();
    }

    Yql::DqsProto::ClusterStatusResponse::WaitInfo GetSingleWaitInfo() const {
        const auto status = GetClusterStatus(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(status.WaitListSize(), 1);
        return status.GetWaitList(0);
    }

    void AssertWaitInfo(const TString& state, ui64 elapsedMs) const
    {
        const auto waitInfo = GetSingleWaitInfo();
        UNIT_ASSERT_VALUES_EQUAL(waitInfo.GetWaitState(), state);
        UNIT_ASSERT_VALUES_EQUAL(waitInfo.GetAllocationTimeoutElapsedMs(), elapsedMs);
    }

    void AssertAllocationTimeout(const TActorId& sender) const {
        const auto response = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(
            sender,
            TDuration::Seconds(5));
        UNIT_ASSERT(response->Get()->Record.HasError());
        UNIT_ASSERT(response->Get()->Record.GetError().GetStatusCode() == NDqProto::StatusIds::LIMIT_EXCEEDED);
        UNIT_ASSERT(response->Get()->Record.GetError().GetAllocationErrorReason() == NDqProto::ALLOCATION_TIMEOUT);
    }

    void DropAllocatedWorkers(
        const TActorId& sender,
        const TEvAllocateWorkersResponse::TPtr& allocation) const
    {
        auto notify = MakeHolder<TEvFreeWorkersNotify>(allocation->Get()->Record.GetNodes().GetResourceId());
        for (const auto& worker : allocation->Get()->Record.GetNodes().GetWorker()) {
            notify->Record.AddFailedWorkerGuid(worker.GetGuid());
        }
        ActorRuntime_->Send(new IEventHandle(
            GetGwmActorId(), sender, notify.Release()));
    }

    ui32 NodeId(ui32 id = 0) const {
        return ActorRuntime_->GetNodeId(id);
    }

    void RegisterNodeInGwm(
        ui32 nodeId,
        const TVector<TString>& files,
        const TString& clusterName = "plato") const
    {
        Yql::DqsProto::RegisterNodeRequest req;
        req.SetCapabilities(Yql::DqsProto::RegisterNodeRequest::ECAP_RUNEXE);
        req.SetNodeId(nodeId);
        req.SetPort(1);
        req.SetRole("worker_node");
        req.SetAddress("Address");
        req.SetRevision(GetProgramHash());
        req.SetRunningWorkers(1);
        req.SetClusterName(clusterName);
        req.MutableKnownNodes()->Add(NodeId());
        req.MutableKnownNodes()->Add(nodeId);
        req.MutableGuid()->SetDw0(1);
        req.MutableGuid()->SetDw1(1);
        req.MutableGuid()->SetDw2(1);
        req.MutableGuid()->SetDw3(nodeId);

        for (const auto& file : files) {
            auto fileOnNode = req.AddFilesOnNode();
            fileOnNode->SetObjectId(file + "_id");
        }

        auto ev = MakeHolder<TEvRegisterNode>(req);
        const auto sender = ActorRuntime_->AllocateEdgeActor();
        ActorRuntime_->Send(new IEventHandle(GetGwmActorId(), sender, ev.Release()));

        ActorRuntime_->GrabEdgeEvent<TEvRegisterNodeResponse>(sender);
    }

protected:
    THolder<NActors::TTestActorRuntimeBase> ActorRuntime_;
    TIntrusivePtr<NKikimr::NMiniKQL::IFunctionRegistry> FunctionRegistry_;
    bool UseDirectGwmActorId_ = false;
    TTempFileHandle ResourceFile_;
    TIntrusivePtr<TSensorsGroup> Sensors_;

    virtual TVector<TResourceManagerOptions> GetResourceUploaderOptions() const {
        return {};
    }

    virtual TMaybe<size_t> GetTargetCapacity() const
    {
        return Nothing();
    }

    virtual NProto::TDqConfig::TScheduler GetSchedulerConfig() const {
        return {};
    }
};

class TGlobalWorkerManagerWarmupTest: public TGlobalWorkerManagerTest {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerWarmupTest);
    UNIT_TEST(UsesConfiguredUploadLocationFromServiceNode)
    UNIT_TEST_SUITE_END();

    void UsesConfiguredUploadLocationFromServiceNode() {
        const THashSet<TString> ids = {"udf-one", "udf-two"};
        const auto sender = ActorRuntime_->AllocateEdgeActor();
        Yql::DqsProto::RegisterNodeRequest request;
        request.SetRole("service_node");
        request.SetNodeId(NodeId(1));
        request.MutableGuid()->SetDw0(1);
        request.SetRevision("service-revision");
        for (const auto& id : ids) {
            request.AddFilesOnNode()->SetObjectId(id);
        }
        request.AddFilesOnNode()->SetObjectId("service-revision");
        ActorRuntime_->Send(new IEventHandle(MakeWorkerManagerActorID(NodeId()), sender, new TEvRegisterNode(request)));
        ActorRuntime_->GrabEdgeEvent<TEvRegisterNodeResponse>(sender);

        ui32 workerId = 100;
        for (const auto& options : GetResourceUploaderOptions()) {
            Yql::DqsProto::RegisterNodeRequest worker;
            worker.SetRole("worker_node");
            worker.MutableGuid()->SetDw0(++workerId);
            worker.SetNodeId(NodeId(6) + workerId);
            worker.SetClusterName(options.YtBackend.GetClusterName());
            worker.AddKnownNodes(NodeId());
            ActorRuntime_->Send(new IEventHandle(MakeWorkerManagerActorID(NodeId()), sender, new TEvRegisterNode(worker)));
            const auto event = ActorRuntime_->GrabEdgeEvent<TEvRegisterNodeResponse>(sender);
            const auto& response = event->Get()->Record.GetResponse();
            AssertWarmupGroups(response.GetDownloadGroups(), TWarmupGroups{
                {{options.YtBackend.GetProxyAddress(), options.UploadPrefix}, ids}});
            const auto& legacyFiles = response.GetDownloadList();
            UNIT_ASSERT_VALUES_EQUAL(legacyFiles.size(), ids.size());
            THashSet<TString> legacyIds;
            for (const auto& file : legacyFiles) {
                UNIT_ASSERT(legacyIds.insert(file.GetObjectId()).second);
                UNIT_ASSERT(ids.contains(file.GetObjectId()));
            }
        }
    }

protected:
    TVector<TResourceManagerOptions> GetResourceUploaderOptions() const override {
        TVector<TResourceManagerOptions> result;
        for (const TString cluster : {"cluster-one", "cluster-two"}) {
            auto& options = result.emplace_back();
            options.YtBackend.SetClusterName(cluster);
            options.YtBackend.SetProxyAddress(cluster + ".yt");
            options.YtBackend.SetUploadPrefix("//unused-backend-prefix");
            options.UploadPrefix = "//gwm/" + cluster;
        }
        return result;
    }
};

class TGlobalWorkerManagerGraphLimitTest
    : public TGlobalWorkerManagerTest
{
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerGraphLimitTest);
    UNIT_TEST(RejectsGraphAboveSchedulerMaximum);
    UNIT_TEST(RejectsGraphWithLooserUserLimit);
    UNIT_TEST(AllocatesGraphAtLimit);
    UNIT_TEST(RejectsGraphWhenQueueFull);
    UNIT_TEST(QueuesGraphAboveCurrentCapacity);
    UNIT_TEST(RejectsPositiveRequestWithZeroTarget);
    UNIT_TEST(RejectsPositiveRequestWithZeroWindow);
    UNIT_TEST(AllocatesWithoutConfiguredTarget);
    UNIT_TEST(QueuesWithoutConfiguredTarget);
    UNIT_TEST_SUITE_END();

    void SetUp() override
    {
        // Each case initializes GWM with its own target and scheduler configuration.
    }

    void RejectsGraphAboveSchedulerMaximum()
    {
        Initialize(4);
        CheckSchedulerMaximum();
    }

    void RejectsGraphWithLooserUserLimit()
    {
        NProto::TDqConfig::TScheduler config;
        config.SetLimitRunningTasksPerUserPercent(100);
        Initialize(4, config);
        CheckSchedulerMaximum();
    }

    void AllocatesGraphAtLimit()
    {
        Initialize(4);
        SetupWorkerNodes({{}, {}, {}, {}, {}, {}});
        CheckAllocation();
    }

    void RejectsGraphWhenQueueFull()
    {
        NProto::TDqConfig::TScheduler config;
        config.SetMaxOperations(1);
        Initialize(4, config);
        SetupWorkerNodes({{}, {}, {}, {}, {}, {}});
        const auto sender = ActorRuntime_->AllocateEdgeActor();
        auto request = MakeHolder<TEvAllocateWorkersRequest>(2U, "QueuedUser");
        for (int index = 0; index < 2; ++index) {
            request->Record.AddWorkerFilterPerTask()->AddFile()->SetObjectId("missing-file");
        }
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()), sender, request.Release()));
        const auto counters = Sensors_->GetSubgroup("component", "scheduler");
        ActorRuntime_->WaitFor("queue to fill", [&] {
            return counters->GetCounter("QueueSizeForLarge")->Val() == 1;
        }, TDuration::Seconds(5));

        AssertRejected(/*count*/ 4, /*limit*/ 3, /*target*/ 4, "KeepReserveForLiteralRequests");
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("QueueSizeForLarge")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("KnownUsers")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("RunningTotal")->Val(), 0);
    }

    void QueuesGraphAboveCurrentCapacity()
    {
        Initialize(4);
        CheckQueueing();
    }

    void RejectsPositiveRequestWithZeroTarget()
    {
        Initialize(0);
        AssertRejected(/*count*/ 1, /*limit*/ 0, /*target*/ 0, "target capacity");
        SetupWorkerNodes({{}});
        AssertRejected(/*count*/ 1, /*limit*/ 0, /*target*/ 0, "target capacity");
    }

    void RejectsPositiveRequestWithZeroWindow()
    {
        NProto::TDqConfig::TScheduler config;
        config.SetLimitTasksPerWindow(true);
        config.SetLimiterNumerator(0);
        Initialize(4, config);
        AssertRejected(/*count*/ 1, /*limit*/ 0, /*target*/ 4, "LimitTasksPerWindow");
    }

    void AllocatesWithoutConfiguredTarget()
    {
        Initialize(Nothing(), MakeRunningLimiterConfig());
        SetupWorkerNodes({{}, {}, {}, {}});
        CheckAllocation();
    }

    void QueuesWithoutConfiguredTarget()
    {
        Initialize(Nothing(), MakeRunningLimiterConfig());
        CheckQueueing();
    }

private:
    void CheckSchedulerMaximum()
    {
        AssertRejected(/*count*/ 4, /*limit*/ 3, /*target*/ 4, "KeepReserveForLiteralRequests");
        SetupWorkerNodes({{}, {}, {}, {}, {}, {}});
        AssertRejected(/*count*/ 4, /*limit*/ 3, /*target*/ 4, "KeepReserveForLiteralRequests");
        const auto counters = Sensors_->GetSubgroup("component", "scheduler");
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("QueueSizeForLarge")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("KnownUsers")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("RunningTotal")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(Sensors_->GetSubgroup("counters", "gwm")
            ->GetSubgroup("component", "requests")->GetCounter("RejectedGraphTaskLimit")->Val(), 2);
    }

    void CheckAllocation()
    {
        const auto executer = ActorRuntime_->AllocateEdgeActor();
        const auto allocator = RegisterResourceAllocator(3U, executer);
        auto request = MakeAllocationRequest(TVector<TVector<TString>>(3U));
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()), allocator, request.Release()));
        const auto response = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(executer, TDuration::Seconds(5));
        UNIT_ASSERT(response);
        UNIT_ASSERT(!response->Get()->Record.HasError());
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetWorkers().WorkerSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(Sensors_->GetSubgroup("counters", "gwm")
            ->GetSubgroup("component", "requests")->GetCounter("RejectedGraphTaskLimit")->Val(), 0);
    }

    void CheckQueueing()
    {
        SetupWorkerNodes({{}});
        const auto sender = ActorRuntime_->AllocateEdgeActor();
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()), sender,
            new TEvAllocateWorkersRequest(3U, "QueuedUser")));
        const auto counters = Sensors_->GetSubgroup("component", "scheduler");
        ActorRuntime_->WaitFor("graph to queue", [&] {
            return counters->GetCounter("QueueSizeForLarge")->Val() == 1;
        }, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(Sensors_->GetSubgroup("counters", "gwm")
            ->GetSubgroup("component", "requests")->GetCounter("RejectedGraphTaskLimit")->Val(), 0);
    }

    void AssertRejected(ui32 count, size_t limit, size_t target, const char* source)
    {
        const auto executer = ActorRuntime_->AllocateEdgeActor();
        const auto allocator = RegisterResourceAllocator(count, executer);
        auto request = MakeAllocationRequest(TVector<TVector<TString>>(count), "TraceId", "RejectedUser");
        request->Record.SetAllocationTimeoutMs(1000);
        auto* file = request->Record.AddFiles();
        file->SetLocalPath("/no/such/file");
        file->SetObjectId("missing-file-id");
        file->SetObjectType(Yql::DqsProto::TFile::EUDF_FILE);
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()), allocator, request.Release()));
        const auto response = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(executer, TDuration::Seconds(5));
        UNIT_ASSERT(response);
        UNIT_ASSERT(response->Get()->Record.HasError());
        const auto& error = response->Get()->Record.GetError();
        UNIT_ASSERT(error.GetStatusCode() == NYql::NDqProto::StatusIds::LIMIT_EXCEEDED);
        UNIT_ASSERT(error.GetAllocationErrorReason() == NDqProto::ALLOCATION_ERROR_REASON_UNSPECIFIED);
        UNIT_ASSERT(!NCommon::IsRetriable(error.GetStatusCode()));
        UNIT_ASSERT(NCommon::NeedFallback(error.GetStatusCode()));
        UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), TStringBuilder() << "graph task limit of " << limit);
        UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), TStringBuilder() << "target capacity: " << target);
        UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), TStringBuilder() << "; source: " << source << ")");
    }
};

class TGlobalWorkerManagerRunningLimiterTest: public TGlobalWorkerManagerTest {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerRunningLimiterTest);
    UNIT_TEST(RejectsOversizedRequestWithoutRetries);
    UNIT_TEST(UsesTargetCapacityAndQueuesAtLimit);
    UNIT_TEST_SUITE_END();

    void RejectsOversizedRequestWithoutRetries() {
        const auto schedulerCounters = Sensors_->GetSubgroup("component", "scheduler");
        for (const bool workersAvailable : {false, true}) {
            if (workersAvailable) {
                SetupWorkerNodes({{}, {}, {}, {}, {}, {}});
            }

            const auto executer = ActorRuntime_->AllocateEdgeActor();
            const auto allocator = RegisterResourceAllocator(6U, executer);
            auto request = MakeAllocationRequest(TVector<TVector<TString>>(6U));
            auto* file = request->Record.AddFiles();
            file->SetLocalPath("/no/such/file");
            file->SetObjectId("missing-file-id");
            file->SetObjectType(Yql::DqsProto::TFile::EUDF_FILE);
            ActorRuntime_->Send(new IEventHandle(
                MakeWorkerManagerActorID(NodeId()),
                allocator,
                request.Release()));

            const auto response = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(executer);
            UNIT_ASSERT(response->Get()->Record.HasError());
            const auto& error = response->Get()->Record.GetError();
            UNIT_ASSERT(error.GetStatusCode() == NYql::NDqProto::StatusIds::LIMIT_EXCEEDED);
            UNIT_ASSERT(!NCommon::IsRetriable(error.GetStatusCode()));
            UNIT_ASSERT(NCommon::NeedFallback(error.GetStatusCode()));
            UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), "Request needs 6 DQ slots");
            UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), "per-user running limit of 5");
            UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->GetCounter("QueueSizeForLarge")->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->GetCounter("RunningTotal")->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->GetCounter("KnownUsers")->Val(), 0);
        }

        const auto executer = ActorRuntime_->AllocateEdgeActor();
        const auto allocator = RegisterResourceAllocator(5U, executer);
        auto request = MakeAllocationRequest(TVector<TVector<TString>>(5U));
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            allocator,
            request.Release()));
        const auto response = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(executer);
        UNIT_ASSERT(!response->Get()->Record.HasError());
    }

    void UsesTargetCapacityAndQueuesAtLimit() {
        SetupWorkerNodes({
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
        });

        // Each test worker sends one heartbeat. Drive allocation explicitly before it expires.
        const auto processAndGetResponse = [&](const TActorId& executer) {
            RunGwmTick();
            return ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(executer);
        };

        const auto firstExecuter = ActorRuntime_->AllocateEdgeActor();
        const auto firstAllocator = RegisterResourceAllocator(3U, firstExecuter);
        auto firstRequest = MakeAllocationRequest(TVector<TVector<TString>>(3U));
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            firstAllocator,
            firstRequest.Release()));
        const auto firstResponse = processAndGetResponse(firstExecuter);
        UNIT_ASSERT(!firstResponse->Get()->Record.HasError());

        const auto secondExecuter = ActorRuntime_->AllocateEdgeActor();
        const auto secondAllocator = RegisterResourceAllocator(2U, secondExecuter);
        auto secondRequest = MakeAllocationRequest(TVector<TVector<TString>>(2U), "SecondTraceId");
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            secondAllocator,
            secondRequest.Release()));
        const auto secondResponse = processAndGetResponse(secondExecuter);
        UNIT_ASSERT(!secondResponse->Get()->Record.HasError());

        const auto queuedExecuter = ActorRuntime_->AllocateEdgeActor();
        const auto queuedAllocator = RegisterResourceAllocator(1U, queuedExecuter);
        auto queuedRequest = MakeAllocationRequest({{}}, "QueuedTraceId");
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            queuedAllocator,
            queuedRequest.Release()));

        const auto schedulerCounters = Sensors_->GetSubgroup("component", "scheduler");
        ActorRuntime_->WaitFor(
            "request at per-user limit to be queued",
            [&] {
                return schedulerCounters->GetCounter("QueueSizeForSmall")->Val() == 1;
            },
            TDuration::Seconds(5));

        const auto otherExecuter = ActorRuntime_->AllocateEdgeActor();
        const auto otherAllocator = RegisterResourceAllocator(1U, otherExecuter);
        auto otherRequest = MakeAllocationRequest({{}}, "OtherTraceId", "OtherUser");
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            otherAllocator,
            otherRequest.Release()));
        const auto otherResponse = processAndGetResponse(otherExecuter);
        UNIT_ASSERT(!otherResponse->Get()->Record.HasError());

        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            firstAllocator,
            new TEvFreeWorkersNotify(firstResponse->Get()->Record.GetWorkers().GetResourceId())));
        const auto queuedResponse = processAndGetResponse(queuedExecuter);
        UNIT_ASSERT(!queuedResponse->Get()->Record.HasError());
    }

protected:
    TVector<TResourceManagerOptions> GetResourceUploaderOptions() const override {
        return {MakeTargetCapacityOption(10U)};
    }

    TMaybe<size_t> GetTargetCapacity() const override
    {
        return ComputeTargetCapacity(GetResourceUploaderOptions());
    }

    NProto::TDqConfig::TScheduler GetSchedulerConfig() const override {
        return MakeRunningLimiterConfig();
    }
};

class TGlobalWorkerManagerRunningLimiterAllocationTimeoutTest
    : public TGlobalWorkerManagerTest
{
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerRunningLimiterAllocationTimeoutTest);
    UNIT_TEST(QuotaOnlyWaitDoesNotTimeout);
    UNIT_TEST(TimeoutPreservesRunningQuota);
    UNIT_TEST(CapacityRecoveryClearsQuotaWaitTimeout);
    UNIT_TEST(CancellationPreservesOtherUserQuota);
    UNIT_TEST_SUITE_END();

    void SetUp() override
    {
        TGlobalWorkerManagerTest::SetUp(false);
        UseManualGwmTicks();
        SetupWorkerNodes({{}, {}, {}, {}});
    }

    void QuotaOnlyWaitDoesNotTimeout()
    {
        const auto occupied = ActorRuntime_->AllocateEdgeActor();
        Allocate(occupied, "limited-user", 2);
        const auto waiting = ActorRuntime_->AllocateEdgeActor();
        SendRequest(waiting, "limited-user", 1, 1000);
        RunGwmTick();

        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(1500));
        RunGwmTick();
        AssertWaitingWithoutCountdown(2);
    }

    void TimeoutPreservesRunningQuota()
    {
        const auto occupied = ActorRuntime_->AllocateEdgeActor();
        Allocate(occupied, "limited-user", 2);
        const auto other = ActorRuntime_->AllocateEdgeActor();
        const auto otherResourceId = Allocate(other, "other-user", 2);
        const auto waiting = ActorRuntime_->AllocateEdgeActor();
        SendRequest(waiting, "limited-user", 1, 1000);
        RunGwmTick();
        UNIT_ASSERT_VALUES_EQUAL(GetSingleWaitInfo().GetWaitState(), "NotAllocatedNoFreeCapacity");

        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(1000));
        RunGwmTick();
        AssertAllocationTimeout(waiting);
        AssertAccounting(4, 0);

        Free(other, otherResourceId);
        SendRequest(waiting, "limited-user", 1, 1000);
        RunGwmTick();
        AssertWaitingWithoutCountdown(2);
    }

    void CapacityRecoveryClearsQuotaWaitTimeout()
    {
        const auto occupied = ActorRuntime_->AllocateEdgeActor();
        Allocate(occupied, "limited-user", 2);
        const auto other = ActorRuntime_->AllocateEdgeActor();
        const auto otherResourceId = Allocate(other, "other-user", 2);
        const auto waiting = ActorRuntime_->AllocateEdgeActor();
        SendRequest(waiting, "limited-user", 1, 1000);
        RunGwmTick();
        UNIT_ASSERT_VALUES_EQUAL(GetSingleWaitInfo().GetWaitState(), "NotAllocatedNoFreeCapacity");

        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(1000));
        UNIT_ASSERT_VALUES_EQUAL(GetSingleWaitInfo().GetAllocationTimeoutElapsedMs(), 1000);
        Free(other, otherResourceId);
        RunGwmTick();
        AssertWaitingWithoutCountdown(2);

        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(1500));
        RunGwmTick();
        AssertWaitingWithoutCountdown(2);
    }

    void CancellationPreservesOtherUserQuota()
    {
        const auto canceled = ActorRuntime_->AllocateEdgeActor();
        Allocate(canceled, "limited-user", 2);
        const auto other = ActorRuntime_->AllocateEdgeActor();
        const auto otherResourceId = Allocate(other, "other-user", 2);
        SendRequest(canceled, "limited-user", 1, 1000);
        RunGwmTick();
        UNIT_ASSERT_VALUES_EQUAL(GetSingleWaitInfo().GetWaitState(), "NotAllocatedNoFreeCapacity");

        Free(canceled, 0);
        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(1500));
        RunGwmTick();
        AssertAccounting(2, 0);

        const auto waiting = ActorRuntime_->AllocateEdgeActor();
        SendRequest(waiting, "other-user", 1, 1000);
        RunGwmTick();
        AssertWaitingWithoutCountdown(2);

        Free(other, otherResourceId);
        RunGwmTick();
        AssertAllocated(waiting, 1);
        AssertAccounting(1, 0);
    }

protected:
    TVector<TResourceManagerOptions> GetResourceUploaderOptions() const override
    {
        return {MakeTargetCapacityOption(4U)};
    }

    NProto::TDqConfig::TScheduler GetSchedulerConfig() const override
    {
        return MakeRunningLimiterConfig();
    }

private:
    void SendRequest(const TActorId& sender, const TString& user, ui32 count, ui64 timeoutMs) const
    {
        auto request = MakeAllocationRequest(TVector<TVector<TString>>(count), user, user);
        request->Record.SetAllocationTimeoutMs(timeoutMs);
        ActorRuntime_->Send(new IEventHandle(GetGwmActorId(), sender, request.Release()));
    }

    ui64 AssertAllocated(const TActorId& sender, ui32 count) const
    {
        const auto response = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(
            sender, TDuration::Seconds(5));
        UNIT_ASSERT(!response->Get()->Record.HasError());
        UNIT_ASSERT(response->Get()->Record.HasNodes());
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetNodes().WorkerSize(), count);
        return response->Get()->Record.GetNodes().GetResourceId();
    }

    ui64 Allocate(const TActorId& sender, const TString& user, ui32 count) const
    {
        SendRequest(sender, user, count, 0);
        RunGwmTick();
        return AssertAllocated(sender, count);
    }

    void AssertAccounting(i64 running, i64 queued) const
    {
        UNIT_ASSERT_VALUES_EQUAL(GetClusterStatus(TDuration::Seconds(5)).WaitListSize(), queued);

        const auto counters = Sensors_->GetSubgroup("component", "scheduler");
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("RunningTotal")->Val(), running);
    }

    void AssertWaitingWithoutCountdown(i64 running) const
    {
        AssertWaitInfo("NotAllocatedUnclassified", 0);
        AssertAccounting(running, 1);
    }
};

class TGlobalWorkerManagerRunningLimiterShrinkTest: public TGlobalWorkerManagerTest {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerRunningLimiterShrinkTest);
    UNIT_TEST(QueuesRequestsAboveCurrentCapacity);
    UNIT_TEST_SUITE_END();

    void QueuesRequestsAboveCurrentCapacity() {
        SetupWorkerNodes({
            {},
            {},
            {},
            {},
            {},
            {},
        });

        const auto queuedSender = ActorRuntime_->AllocateEdgeActor();
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            queuedSender,
            new TEvAllocateWorkersRequest(8U, "QueuedUser")));

        const auto schedulerCounters = Sensors_->GetSubgroup("component", "scheduler");
        ActorRuntime_->WaitFor(
            "request above current capacity to be queued",
            [&] {
                return schedulerCounters->GetCounter("QueueSizeForLarge")->Val() == 1;
            },
            TDuration::Seconds(5));

        const auto secondExecuter = ActorRuntime_->AllocateEdgeActor();
        const auto secondAllocator = RegisterResourceAllocator(8U, secondExecuter);
        auto secondRequest = MakeAllocationRequest(
            TVector<TVector<TString>>(8U),
            "SecondTraceId",
            "SecondUser");
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            secondAllocator,
            secondRequest.Release()));
        ActorRuntime_->WaitFor(
            "second request above current capacity to be queued",
            [&] {
                return schedulerCounters->GetCounter("QueueSizeForLarge")->Val() == 2;
            },
            TDuration::Seconds(5));

        ActorRuntime_->Send(new IEventHandle(
            secondAllocator,
            ActorRuntime_->AllocateEdgeActor(),
            new TEvents::TEvPoison()));
        ActorRuntime_->WaitFor(
            "cancelled request above current capacity to leave the queue",
            [&] {
                return schedulerCounters->GetCounter("QueueSizeForLarge")->Val() == 1;
            },
            TDuration::Seconds(5));
    }

protected:
    TVector<TResourceManagerOptions> GetResourceUploaderOptions() const override {
        return {
            MakeTargetCapacityOption(4U, 2),
            MakeTargetCapacityOption(6U, 2),
        };
    }

    TMaybe<size_t> GetTargetCapacity() const override
    {
        return ComputeTargetCapacity(GetResourceUploaderOptions());
    }

    NProto::TDqConfig::TScheduler GetSchedulerConfig() const override {
        return MakeRunningLimiterConfig();
    }
};

class TGlobalWorkerManagerControlRemovalTest: public TGlobalWorkerManagerTest {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerControlRemovalTest);
    UNIT_TEST(OperationStopBypassesAllocationLimits);
    UNIT_TEST(EarlyFreeRemovesOnlyMatchingQueuedRequest);
    UNIT_TEST(TwoEarlyFreesRemoveBothQueuedRequests);
    UNIT_TEST(ZeroIdFreeRemovesAllSenderState);
    UNIT_TEST(UploadFailureKeepsOtherRequestFromSameSender);
    UNIT_TEST_SUITE_END();

    void OperationStopBypassesAllocationLimits() {
        SetupWorkerNodes({
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
        });

        const TString stoppedOperationId = "StoppedOperation";
        const auto stoppedOperation = ActorRuntime_->AllocateEdgeActor();
        auto queuedRequest = MakeHolder<TEvAllocateWorkersRequest>(1U, "Username");
        queuedRequest->Record.SetTraceId(stoppedOperationId);
        auto* workerFilter = queuedRequest->Record.AddWorkerFilterPerTask();
        workerFilter->AddFile()->SetObjectId("missing_file");
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            stoppedOperation,
            queuedRequest.Release()));

        const auto executer = ActorRuntime_->AllocateEdgeActor();
        const auto allocator = RegisterResourceAllocator(2U, executer);
        auto allocationRequest = MakeAllocationRequest(TVector<TVector<TString>>(2U));
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            allocator,
            allocationRequest.Release()));
        const auto allocationResponse = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(executer);
        UNIT_ASSERT(!allocationResponse->Get()->Record.HasError());

        const auto schedulerCounters = Sensors_->GetSubgroup("component", "scheduler");
        ActorRuntime_->WaitFor(
            "queued request to appear in metrics",
            [&] {
                return schedulerCounters->GetCounter("QueueSizeForSmall")->Val() == 1;
            },
            TDuration::Seconds(5));

        Yql::DqsProto::OperationStopRequest stopRequest;
        stopRequest.SetOperationId(stoppedOperationId);
        const auto stopSender = ActorRuntime_->AllocateEdgeActor();
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            stopSender,
            new TEvOperationStop(stopRequest)));

        UNIT_ASSERT(ActorRuntime_->GrabEdgeEvent<TEvOperationStopResponse>(stopSender));
        UNIT_ASSERT(ActorRuntime_->GrabEdgeEvent<TEvDqFailure>(stoppedOperation));
        ActorRuntime_->WaitFor(
            "queued request to be removed",
            [&] {
                return schedulerCounters->GetCounter("QueueSizeForSmall")->Val() == 0;
            },
            TDuration::Seconds(5));
    }

    void EarlyFreeRemovesOnlyMatchingQueuedRequest() {
        SetupWorkerNodes({
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
        });

        const auto first = QueueUnavailableRequest("FirstTraceId", "first-file");
        const auto second = QueueUnavailableRequest("SecondTraceId", "second-file");

        WaitForSmallQueueSize(2);

        ActorRuntime_->Send(new IEventHandle(
            second,
            ActorRuntime_->AllocateEdgeActor(),
            new TEvents::TEvPoison()));
        WaitForSmallQueueSize(1);
        UNIT_ASSERT_VALUES_EQUAL(GetQueryStatus("SecondTraceId"), "Executing");
        UNIT_ASSERT_VALUES_EQUAL(GetQueryStatus("FirstTraceId"), "Uploading artifacts");

        ActorRuntime_->Send(new IEventHandle(
            first,
            ActorRuntime_->AllocateEdgeActor(),
            new TEvents::TEvPoison()));
        WaitForSmallQueueSize(0);
    }

    void TwoEarlyFreesRemoveBothQueuedRequests() {
        SetupWorkerNodes({
            {"file0"},
            {"file0"},
        });

        const auto first = QueueUnavailableRequest("FirstTraceId", "first-file");
        const auto second = QueueUnavailableRequest("SecondTraceId", "second-file");
        WaitForSmallQueueSize(2);

        ActorRuntime_->Send(new IEventHandle(
            first,
            ActorRuntime_->AllocateEdgeActor(),
            new TEvents::TEvPoison()));
        ActorRuntime_->Send(new IEventHandle(
            second,
            ActorRuntime_->AllocateEdgeActor(),
            new TEvents::TEvPoison()));
        WaitForSmallQueueSize(0);
    }

    void ZeroIdFreeRemovesAllSenderState() {
        SetupWorkerNodes({
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
            {"file0"},
        });

        const auto sender = ActorRuntime_->AllocateEdgeActor();
        auto firstRequest = MakeHolder<TEvAllocateWorkersRequest>(1U, "FirstUser");
        firstRequest->Record.SetTraceId("FirstTraceId");
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            sender,
            firstRequest.Release()));
        const auto firstResponse = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender);
        UNIT_ASSERT(!firstResponse->Get()->Record.HasError());

        auto secondRequest = MakeHolder<TEvAllocateWorkersRequest>(1U, "SecondUser");
        secondRequest->Record.SetTraceId("SecondTraceId");
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            sender,
            secondRequest.Release()));
        const auto secondResponse = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender);
        UNIT_ASSERT(!secondResponse->Get()->Record.HasError());

        for (const ui64 timeoutMs : {0, 1000}) {
            auto queuedRequest = MakeHolder<TEvAllocateWorkersRequest>(1U, "QueuedUser");
            queuedRequest->Record.SetAllocationTimeoutMs(timeoutMs);
            queuedRequest->Record.AddWorkerFilterPerTask()->AddFile()->SetObjectId("missing-file");
            ActorRuntime_->Send(new IEventHandle(GetGwmActorId(), sender, queuedRequest.Release()));
        }

        const auto schedulerCounters = Sensors_->GetSubgroup("component", "scheduler");
        const auto runningTotal = schedulerCounters->GetCounter("RunningTotal");
        ActorRuntime_->WaitFor(
            "sender state to be accounted",
            [&] {
                return runningTotal->Val() == 2 &&
                    schedulerCounters->GetCounter("QueueSizeForSmall")->Val() == 2;
            },
            TDuration::Seconds(5));

        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            sender,
            new TEvFreeWorkersNotify(0)));
        ActorRuntime_->WaitFor(
            "zero-id free to remove all sender state",
            [&] {
                return runningTotal->Val() == 0 &&
                    schedulerCounters->GetCounter("QueueSizeForSmall")->Val() == 0;
            },
            TDuration::Seconds(5));
    }

    void UploadFailureKeepsOtherRequestFromSameSender() {
        SetupWorkerNodes({{}, {}, {}, {}, {}, {}});

        const auto sender = ActorRuntime_->AllocateEdgeActor();
        auto waitingRequest = MakeClusterAllocationRequest("unavailable-cluster");
        waitingRequest->Record.SetTraceId("KeepQueued");
        ActorRuntime_->Send(new IEventHandle(GetGwmActorId(), sender, waitingRequest.Release()));

        auto failedRequest = MakeHolder<TEvAllocateWorkersRequest>(2U, "Username");
        failedRequest->Record.SetTraceId("FailedUpload");
        failedRequest->Record.SetAllocationTimeoutMs(1000);
        auto* file = failedRequest->Record.AddFiles();
        file->SetLocalPath("/no/such/file");
        file->SetObjectId("missing-file-id");
        file->SetName("missing");
        file->SetObjectType(Yql::DqsProto::TFile::EUDF_FILE);
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            sender,
            failedRequest.Release()));

        const auto failedResponse = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender);
        UNIT_ASSERT(failedResponse->Get()->Record.HasError());
        UNIT_ASSERT(
            failedResponse->Get()->Record.GetError().GetStatusCode() ==
            NYql::NDqProto::StatusIds::EXTERNAL_ERROR);

        UNIT_ASSERT_VALUES_EQUAL(GetSingleWaitInfo().GetOperationId(), "KeepQueued");

        auto allocationRequest = MakeAllocationRequest(TVector<TVector<TString>>(2U));
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            sender,
            allocationRequest.Release()));
        const auto allocationResponse = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(
            sender, TDuration::Seconds(5));
        UNIT_ASSERT(allocationResponse);
        UNIT_ASSERT(allocationResponse->Get()->Record.HasNodes());
        UNIT_ASSERT_VALUES_EQUAL(allocationResponse->Get()->Record.GetNodes().WorkerSize(), 2);
    }

protected:
    TVector<TResourceManagerOptions> GetResourceUploaderOptions() const override {
        return {MakeTargetCapacityOption(6U)};
    }

    TMaybe<size_t> GetTargetCapacity() const override
    {
        return ComputeTargetCapacity(GetResourceUploaderOptions());
    }

    NProto::TDqConfig::TScheduler GetSchedulerConfig() const override {
        auto config = MakeRunningLimiterConfig();
        config.SetLimitTasksPerWindow(true);
        config.SetLimiterNumerator(1);
        config.SetLimiterDenumerator(3);
        return config;
    }

private:
    TString GetQueryStatus(const TString& traceId) {
        Yql::DqsProto::QueryStatusRequest request;
        request.SetSession(traceId);
        const auto sender = ActorRuntime_->AllocateEdgeActor();
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            sender,
            new TEvQueryStatus(request)));
        return ActorRuntime_->GrabEdgeEvent<TEvQueryStatusResponse>(sender)
            ->Get()->Record.GetResponse().GetStatus();
    }

    TActorId QueueUnavailableRequest(const TString& traceId, const TString& fileId) {
        const auto executer = ActorRuntime_->AllocateEdgeActor();
        const auto allocator = RegisterResourceAllocator(1U, executer);
        auto request = MakeHolder<TEvAllocateWorkersRequest>(1U, "Username");
        request->Record.SetTraceId(traceId);
        request->Record.AddWorkerFilterPerTask()->AddFile()->SetObjectId(fileId);
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            allocator,
            request.Release()));
        return allocator;
    }

    void WaitForSmallQueueSize(i64 expectedSize) {
        const auto queueSize = Sensors_
            ->GetSubgroup("component", "scheduler")
            ->GetCounter("QueueSizeForSmall");
        ActorRuntime_->WaitFor(
            "small queue size to change",
            [&] {
                return queueSize->Val() == expectedSize;
            },
            TDuration::Seconds(5));
    }
};

class TGlobalWorkerManagerAllocationTimeoutTest: public TGlobalWorkerManagerTest {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerAllocationTimeoutTest);
    UNIT_TEST(PhysicalSlotShortageTimesOut)
    UNIT_TEST(MissingFilesDoNotMaskSlotShortage)
    UNIT_TEST(MissingFilesAloneDoNotTimeout)
    UNIT_TEST(FreeCapacityResetsTimeoutWithBusyReadyWorker)
    UNIT_TEST(ClusterFileWaitDoesNotTimeout)
    UNIT_TEST(ClusterRecoveryRestartsTimeout)
    UNIT_TEST(ClusterShortageCountsEveryTask)
    UNIT_TEST(EnoughClusterSlotsKeepFileWaitAlive)
    UNIT_TEST(AllocationAtDeadlineSucceeds)
    UNIT_TEST(StoppingWorkersDoNotProvideSlots)
    UNIT_TEST(NoWorkersPreserveLegacyOverload)
    UNIT_TEST(UnsetTimeoutWaitsForCapacity)
    UNIT_TEST_SUITE_END();

    void SetUp() override {
        TGlobalWorkerManagerTest::SetUp(false);
        UseManualGwmTicks();
    }

    void PhysicalSlotShortageTimesOut() {
        SetupWorkerNodes({{}});
        AllocateWorkers(MakeAllocationRequest({{}}));
        CheckCapacityShortage(
            MakeAllocationRequest({{}}, "allocation-timeout"),
            /*timeoutMs*/ 1000,
            /*elapsedMs*/ 1000);
    }

    void MissingFilesDoNotMaskSlotShortage() {
        SetupWorkerNodes({{}});

        auto waitingRequest = MakeAllocationRequest(
            {{"missing-resource"}, {"missing-resource"}},
            "insufficient-free-slots");
        CheckCapacityShortage(std::move(waitingRequest), /*timeoutMs*/ 1000, /*elapsedMs*/ 1000);
    }

    void MissingFilesAloneDoNotTimeout() {
        SetupWorkerNodes({{}});

        CheckNoCapacityShortage(
            MakeAllocationRequest({{"missing-resource"}}, "resource-wait"),
            1000,
            TDuration::Seconds(2));
    }

    void FreeCapacityResetsTimeoutWithBusyReadyWorker()
    {
        SetupWorkerNodes({{}});
        AllocateWorkers(MakeAllocationRequest({{}}));

        SendAllocationRequest(MakeAllocationRequest({{"required"}}, "ready-but-occupied"), 1000);
        RunGwmTick();
        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(1000));

        RegisterNodeInGwm(NodeId(1), {"required"});
        RegisterNodeInGwm(NodeId(2), {});
        RunGwmTick();
        AssertWaitInfo("NotAllocatedUnclassified", 0);

        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(1000));
        RunGwmTick();
        UNIT_ASSERT_VALUES_EQUAL(GetSingleWaitInfo().GetAllocationTimeoutElapsedMs(), 0);
    }

    void StoppingWorkersDoNotProvideSlots()
    {
        RegisterNodeInGwm(NodeId(1), {});
        const auto stopSender = ActorRuntime_->AllocateEdgeActor();
        Yql::DqsProto::JobStopRequest stop;
        stop.SetClusterName("plato");
        stop.SetTtlSeconds(30);
        ActorRuntime_->Send(new IEventHandle(GetGwmActorId(), stopSender, new TEvJobStop(stop)));
        ActorRuntime_->GrabEdgeEvent<TEvJobStopResponse>(stopSender);

        auto request = MakeAllocationRequest({{"missing"}}, "stopping-capacity");
        CheckCapacityShortage(std::move(request), /*timeoutMs*/ 1000, /*elapsedMs*/ 1000);
    }

    void NoWorkersPreserveLegacyOverload() {
        SetupWorkerNodes({{}});

        const auto [occupiedSender, occupiedResponse] = AllocateWorkers(
            MakeAllocationRequest({{}}, "capacity-loss-occupied"));

        auto waitingRequest = MakeAllocationRequest({{}}, "capacity-loss-waiting");
        const auto waitingSender = SendAllocationRequest(std::move(waitingRequest), 10);

        DropAllocatedWorkers(occupiedSender, occupiedResponse);

        auto newRequest = MakeAllocationRequest({{}}, "zero-capacity-new-request");
        const auto newSender = SendAllocationRequest(std::move(newRequest), 10);
        const auto newResponse = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(newSender);
        UNIT_ASSERT(
            newResponse->Get()->Record.GetError().GetStatusCode()
            == NDqProto::StatusIds::OVERLOADED);
        UNIT_ASSERT(newResponse->Get()->Record.GetError().GetAllocationErrorReason()
            == NDqProto::ALLOCATION_ERROR_REASON_UNSPECIFIED);

        RunGwmTick();
        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(50));
        RunGwmTick();
        const auto response = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(waitingSender);
        UNIT_ASSERT(response->Get()->Record.GetError().GetStatusCode() == NDqProto::StatusIds::OVERLOADED);
        UNIT_ASSERT(response->Get()->Record.GetError().GetAllocationErrorReason() == NDqProto::ALLOCATION_ERROR_REASON_UNSPECIFIED);
    }

    void UnsetTimeoutWaitsForCapacity()
    {
        SetupWorkerNodes({{}});
        const auto [occupiedSender, occupied] = AllocateWorkers(MakeAllocationRequest({{}}));
        const auto waitingSender = ActorRuntime_->AllocateEdgeActor();
        auto request = MakeAllocationRequest({{}}, "unset-timeout");
        UNIT_ASSERT_VALUES_EQUAL(request->Record.GetAllocationTimeoutMs(), 0);
        ActorRuntime_->Send(new IEventHandle(GetGwmActorId(), waitingSender, request.Release()));
        RunGwmTick();

        ActorRuntime_->AdvanceCurrentTime(TDuration::Seconds(2));
        RunGwmTick();
        AssertWaitInfo("", 0);

        Free(occupiedSender, occupied->Get()->Record.GetNodes().GetResourceId());
        RunGwmTick();
        const auto response = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(waitingSender);
        UNIT_ASSERT(response->Get()->Record.HasNodes());
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetNodes().WorkerSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetClusterStatus().WaitListSize(), 0);
    }

    void ClusterFileWaitDoesNotTimeout()
    {
        RegisterNodeInGwm(NodeId(1), {}, "target-cluster");
        RegisterNodeInGwm(NodeId(2), {"missing-resource"}, "other-cluster");

        auto request = MakeAllocationRequest({{"missing-resource"}}, "cluster-resource-wait");
        request->Record.MutableWorkerFilterPerTask(0)->SetClusterName("target-cluster");
        CheckNoCapacityShortage(std::move(request), 1000, TDuration::Seconds(10));
    }

    void ClusterRecoveryRestartsTimeout()
    {
        RegisterNodeInGwm(NodeId(1), {}, "target-cluster");
        RegisterNodeInGwm(NodeId(2), {}, "other-cluster");
        const auto [occupiedSender, occupied] = AllocateWorkers(
            MakeClusterAllocationRequest("target-cluster"));
        const auto waitingSender = SendAllocationRequest(
            MakeClusterAllocationRequest("target-cluster", {"missing-resource"}), 1000);
        RunGwmTick();
        AssertWaitInfo("NotAllocatedNoFreeCapacity", 0);

        ActorRuntime_->AdvanceCurrentTime(TDuration::Seconds(1));
        Free(occupiedSender, occupied->Get()->Record.GetNodes().GetResourceId());
        RunGwmTick();
        AssertWaitInfo("NotAllocatedUnclassified", 0);
        ActorRuntime_->AdvanceCurrentTime(TDuration::Seconds(2));
        RunGwmTick();
        AssertWaitInfo("NotAllocatedUnclassified", 0);

        ActorRuntime_->Send(new IEventHandle(
            GetGwmActorId(), occupiedSender, MakeClusterAllocationRequest("target-cluster").Release()));
        RunGwmTick();
        UNIT_ASSERT(ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(occupiedSender)->Get()->Record.HasNodes());
        AssertWaitInfo("NotAllocatedNoFreeCapacity", 0);
        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(999));
        RunGwmTick();
        AssertWaitInfo("NotAllocatedNoFreeCapacity", 999);
        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(1));
        RunGwmTick();
        AssertAllocationTimeout(waitingSender);
    }

    void ClusterShortageCountsEveryTask()
    {
        RegisterNodeInGwm(NodeId(1), {}, "target-cluster");
        RegisterNodeInGwm(NodeId(2), {}, "other-cluster");
        RegisterNodeInGwm(NodeId(3), {}, "other-cluster");
        RegisterNodeInGwm(NodeId(4), {}, "other-cluster");

        auto request = MakeAllocationRequest(
            {{"missing-resource"}, {"missing-resource"}, {"missing-resource"}},
            "multi-cluster-shortage");
        request->Record.MutableWorkerFilterPerTask(0)->SetClusterName("target-cluster");
        request->Record.MutableWorkerFilterPerTask(1)->SetClusterName("target-cluster");
        request->Record.MutableWorkerFilterPerTask(2)->SetClusterName("other-cluster");
        CheckCapacityShortage(std::move(request), /*timeoutMs*/ 1000, /*elapsedMs*/ 1000);
    }

    void EnoughClusterSlotsKeepFileWaitAlive()
    {
        RegisterNodeInGwm(NodeId(1), {}, "a");
        RegisterNodeInGwm(NodeId(2), {}, "b");
        RegisterNodeInGwm(NodeId(3), {}, "c");

        auto request = MakeAllocationRequest(
            {{"missing-resource"}, {"missing-resource"}, {"missing-resource"}},
            "mixed-cluster-resource-wait");
        request->Record.MutableWorkerFilterPerTask(0)->SetClusterName("a");
        request->Record.MutableWorkerFilterPerTask(1)->SetClusterName("b");
        CheckNoCapacityShortage(std::move(request), 1000, TDuration::Seconds(10));
    }

    void AllocationAtDeadlineSucceeds()
    {
        RegisterNodeInGwm(NodeId(1), {}, "target-cluster");
        RegisterNodeInGwm(NodeId(2), {}, "other-cluster");
        const auto [occupiedSender, occupied] = AllocateWorkers(
            MakeClusterAllocationRequest("target-cluster"));

        auto request = MakeAllocationRequest({{}}, "cluster-allocation-at-deadline");
        request->Record.MutableWorkerFilterPerTask(0)->SetClusterName("target-cluster");
        const auto sender = SendAllocationRequest(std::move(request), 1000);
        RunGwmTick();
        UNIT_ASSERT_VALUES_EQUAL(GetSingleWaitInfo().GetWaitState(), "NotAllocatedNoFreeCapacity");

        ActorRuntime_->AdvanceCurrentTime(TDuration::MilliSeconds(1000));
        Free(occupiedSender, occupied->Get()->Record.GetNodes().GetResourceId());
        RunGwmTick();

        const auto response = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender);
        UNIT_ASSERT(response->Get()->Record.HasNodes());
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetNodes().GetWorker(0).GetNodeId(), NodeId(1));
        UNIT_ASSERT_VALUES_EQUAL(GetClusterStatus().WaitListSize(), 0);
    }

private:
};

class TGlobalWorkerManagerStartFollowerTest: public TTestBase {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerStartFollowerTest);
    UNIT_TEST(TestJobStopBeforeInitializationReturnsError)
    UNIT_TEST(TestShutdownCookieNotifiesLock)
    UNIT_TEST(TestShutdownCookieIsIdempotent)
    UNIT_TEST(TestShutdownWhileLeaderAllowsAllocate)
    UNIT_TEST(TestRejectBecomeLeaderAfterShutdown)
    UNIT_TEST(TestShutdownKeepsWorkersWhileLockPointsToSelf)
    UNIT_TEST(TestAllocateWaitsForTick)
    UNIT_TEST(TestFollowerLeaderInfoUpdatedAfterShutdown)
    UNIT_TEST(TestFollowerAllocateUploadErrorDoesNotForward)
    UNIT_TEST(TestStopFilterMatchesExistingWorker)
    UNIT_TEST(HashUpgradeStopsOnlyLegacyWorkers)
    UNIT_TEST(TestNonForcedStopDoesNotPoisonBusyWorker)
    UNIT_TEST(TestNonForcedStopDoesNotPoisonAllocatedWorkerBeforeHeartbeat)
    UNIT_TEST(TestForcedStopPoisonsBusyWorker)
    UNIT_TEST(TestActiveStopFilterMatchesLateWorker)
    UNIT_TEST(TestStopFilterExpiresAfterRequestedDuration)
    UNIT_TEST(TestStopFilterDurationIsCapped)
    UNIT_TEST(TestNegativeStopFilterDurationIsRejected)
    UNIT_TEST(TestZeroStopFilterDurationUsesLegacyTtl)
    UNIT_TEST(TestZeroStopFilterDurationExpiresAfterLegacyTtl)
    UNIT_TEST_SUITE_END();

    void SetUp() override {
        InitTestLogger();

        LockProbe_ = MakeIntrusive<TLockProbe>();
        Runtime_.Reset(new NActors::TTestActorRuntimeBase(2, false));
        GwmNodeId_ = Runtime_->GetNodeId(0);
        WorkerNodeId_ = Runtime_->GetNodeId(1);

        const auto nameserverTable = MakeNameserverTable(*Runtime_);
        Runtime_->AddLocalService(
            GetNameserviceActorId(),
            TActorSetupCmd(NYql::NDqs::CreateDynamicNameserver(nameserverTable), TMailboxType::Simple, 0));

        WorkerManagerProbe_ = MakeIntrusive<TWorkerManagerProbeState>();
        Runtime_->AddLocalService(
            MakeWorkerManagerActorID(WorkerNodeId_),
            TActorSetupCmd(new TWorkerManagerProbe(WorkerManagerProbe_), TMailboxType::Simple, 0),
            1);

        auto testCoordinationHelper = MakeIntrusive<TTestCoordinationHelper>(GwmNodeId_, LockProbe_);
        CoordinationHelper_ = testCoordinationHelper;
        const TIntrusivePtr<TSensorsGroup> sensorsPtr = new TSensorsGroup();

        Runtime_->Initialize();
        // Prevent periodic ticks; tests inject them explicitly.
        GwmActorId_ = Runtime_->Register(CreateGlobalWorkerManager(
            CoordinationHelper_,
            TVector<TResourceManagerOptions>{TResourceManagerOptions{}},
            CreateMetricsRegistry(sensorsPtr),
            NProto::TDqConfig::TScheduler(),
            /*scheduleInterval*/ TDuration::Seconds(60)));
        PumpEventsUntil([&testCoordinationHelper]() {
            return testCoordinationHelper->CreateLockCalls > 0;
        });

        UNIT_ASSERT_VALUES_EQUAL(1U, testCoordinationHelper->CreateLockCalls);
    }

    void TearDown() override {
        Runtime_.Reset();
        LockProbe_.Reset();
    }

    void TestJobStopBeforeInitializationReturnsError() {
        const auto response = SendJobStop(TDuration::Zero());

        UNIT_ASSERT(response->Get()->Record.GetError().Contains("Waiting for initialization"));
        UNIT_ASSERT(response->Get()->Record.GetRetryable());
    }

    void TestShutdownCookieNotifiesLock() {
        UNIT_ASSERT_VALUES_EQUAL(0U, LockProbe_->BecomeFollowerCount);
        UNIT_ASSERT_VALUES_EQUAL(0U, LockProbe_->PoisonCount);

        SendShutdownCookie();

        UNIT_ASSERT_VALUES_EQUAL(1U, LockProbe_->BecomeFollowerCount);
        UNIT_ASSERT_VALUES_EQUAL(0U, LockProbe_->PoisonCount);
    }

    void TestShutdownCookieIsIdempotent() {
        SendShutdownCookie();
        SendShutdownCookie();

        UNIT_ASSERT_VALUES_EQUAL(1U, LockProbe_->BecomeFollowerCount);
    }

    void TestShutdownWhileLeaderAllowsAllocate() {
        BecomeLeader();
        RegisterWorker(GwmNodeId_ + 1);
        SendShutdownCookie();

        const auto resp = SendAllocateRequest();
        UNIT_ASSERT(!resp->Get()->Record.HasError());
        UNIT_ASSERT_VALUES_EQUAL(1, resp->Get()->Record.GetNodes().WorkerSize());
    }

    void TestRejectBecomeLeaderAfterShutdown() {
        BecomeLeader();
        RegisterWorker(GwmNodeId_ + 1);
        SendShutdownCookie();
        BecomeLeader();

        const auto resp = SendAllocateRequest();
        UNIT_ASSERT(!resp->Get()->Record.HasError());
        UNIT_ASSERT_VALUES_EQUAL(1, resp->Get()->Record.GetNodes().WorkerSize());
    }

    void TestShutdownKeepsWorkersWhileLockPointsToSelf() {
        BecomeLeader();
        RegisterWorker(GwmNodeId_ + 1);
        SendShutdownCookie();
        BecomeFollower("localhost", "1", GwmNodeId_);

        const auto resp = SendAllocateRequest();
        UNIT_ASSERT(!resp->Get()->Record.HasError());
        UNIT_ASSERT_VALUES_EQUAL(1, resp->Get()->Record.GetNodes().WorkerSize());
    }

    void TestAllocateWaitsForTick() {
        BecomeLeader();
        RegisterWorker(GwmNodeId_ + 1);

        const auto sender = SendAllocateRequestAsync();
        WaitForGwmResponse();

        auto pending = Runtime_->CaptureMailboxEvents(sender.Hint(), sender.NodeId());
        UNIT_ASSERT(!NActors::FindEvent<TEvAllocateWorkersResponse>(pending));
        Runtime_->PushMailboxEventsFront(sender.Hint(), sender.NodeId(), pending);

        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvTick()));
        const auto resp = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender);
        UNIT_ASSERT(!resp->Get()->Record.HasError());
        UNIT_ASSERT_VALUES_EQUAL(1, resp->Get()->Record.GetNodes().WorkerSize());
    }

    void TestFollowerLeaderInfoUpdatedAfterShutdown() {
        BecomeFollower("leader-a", "1111", GwmNodeId_ + 1);

        const auto beforeShutdown = SendGetMasterRequest();
        UNIT_ASSERT_VALUES_EQUAL("leader-a", beforeShutdown->Get()->Record.GetResponse().GetHost());
        UNIT_ASSERT_VALUES_EQUAL(1111U, beforeShutdown->Get()->Record.GetResponse().GetPort());

        SendShutdownCookie();
        BecomeFollower("leader-b", "2222", GwmNodeId_ + 2);

        const auto afterUpdate = SendGetMasterRequest();
        UNIT_ASSERT_VALUES_EQUAL("leader-b", afterUpdate->Get()->Record.GetResponse().GetHost());
        UNIT_ASSERT_VALUES_EQUAL(2222U, afterUpdate->Get()->Record.GetResponse().GetPort());
    }

    void TestFollowerAllocateUploadErrorDoesNotForward() {
        BecomeFollower("localhost", "1", GwmNodeId_ + 1);

        const auto sender = Runtime_->AllocateEdgeActor();
        auto request = MakeHolder<TEvAllocateWorkersRequest>(1, "user");
        auto* file = request->Record.AddFiles();
        file->SetLocalPath("/no/such/file");
        file->SetObjectId("missing-file-id");
        file->SetName("missing");
        file->SetObjectType(Yql::DqsProto::TFile::EUDF_FILE);

        Runtime_->Send(new IEventHandle(GwmActorId_, sender, request.Release()));
        const auto resp = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender);

        UNIT_ASSERT(resp->Get()->Record.HasError());
        UNIT_ASSERT(resp->Get()->Record.GetError().GetStatusCode() == NYql::NDqProto::StatusIds::EXTERNAL_ERROR);
        UNIT_ASSERT(resp->Get()->Record.GetError().GetMessage().Contains("Unknown file"));

        SettleWorkerManagerEvents();
        UNIT_ASSERT(!WorkerManagerProbe_->SawAllocateRequest);

        auto pending = Runtime_->CaptureMailboxEvents(sender.Hint(), sender.NodeId());
        UNIT_ASSERT(!NActors::FindEvent<TEvAllocateWorkersResponse>(pending));
        Runtime_->PushMailboxEventsFront(sender.Hint(), sender.NodeId(), pending);
    }

    void TestActiveStopFilterMatchesLateWorker() {
        BecomeLeader();
        SendJobStop(TDuration::Seconds(30));
        Runtime_->AdvanceCurrentTime(TDuration::Seconds(29));

        RegisterWorker(GwmNodeId_ + 1);

        UNIT_ASSERT(GetOnlyWorker().GetStopping());
    }

    void TestStopFilterMatchesExistingWorker() {
        BecomeLeader();
        RegisterWorker(GwmNodeId_ + 1);

        SendJobStop(TDuration::Seconds(30));

        UNIT_ASSERT(GetOnlyWorker().GetStopping());
    }

    void HashUpgradeStopsOnlyLegacyWorkers()
    {
        BecomeLeader();
        RegisterWorker(WorkerNodeId_, /*runningWorkers*/ 1, "21269087");
        RegisterWorker(WorkerNodeId_ + 1);

        SendJobStop(/*durationSeconds*/ 30, /*force*/ false, GetProgramHash());

        const auto sender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, new TEvClusterStatus()));
        const auto response = Runtime_->GrabEdgeEvent<TEvClusterStatusResponse>(sender);
        const auto& status = response->Get()->Record.GetResponse();
        UNIT_ASSERT_VALUES_EQUAL(2, status.WorkerSize());
        UNIT_ASSERT_VALUES_EQUAL(GetProgramHash(), status.GetRevision());
        for (const auto& worker : status.GetWorker()) {
            if (worker.GetNodeId() == WorkerNodeId_) {
                UNIT_ASSERT_VALUES_EQUAL("21269087", worker.GetRevision());
                UNIT_ASSERT(worker.GetStopping());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(GetProgramHash(), worker.GetRevision());
                UNIT_ASSERT(!worker.GetStopping());
                UNIT_ASSERT_VALUES_EQUAL(1, worker.GetEpoch());
            }
        }
    }

    void TestNonForcedStopDoesNotPoisonBusyWorker() {
        BecomeLeader();
        RegisterWorker(WorkerNodeId_);

        SendJobStop(TDuration::Seconds(30));
        SettleWorkerManagerEvents();

        UNIT_ASSERT(GetOnlyWorker().GetStopping());
        UNIT_ASSERT_VALUES_EQUAL(0U, WorkerManagerProbe_->PoisonCount);
    }

    void TestNonForcedStopDoesNotPoisonAllocatedWorkerBeforeHeartbeat() {
        BecomeLeader();
        RegisterWorker(WorkerNodeId_, 0);

        const auto allocateResponse = SendAllocateRequest();
        UNIT_ASSERT(!allocateResponse->Get()->Record.HasError());
        UNIT_ASSERT_VALUES_EQUAL(1, allocateResponse->Get()->Record.GetNodes().WorkerSize());

        SendJobStop(TDuration::Seconds(30));
        SettleWorkerManagerEvents();

        UNIT_ASSERT(GetOnlyWorker().GetStopping());
        UNIT_ASSERT_VALUES_EQUAL(0U, WorkerManagerProbe_->PoisonCount);

        RegisterWorker(WorkerNodeId_, 0);
        SettleWorkerManagerEvents();

        UNIT_ASSERT_VALUES_EQUAL(0U, WorkerManagerProbe_->PoisonCount);
    }

    void TestForcedStopPoisonsBusyWorker() {
        BecomeLeader();
        RegisterWorker(WorkerNodeId_);

        SendJobStop(TDuration::Zero(), true);
        PumpEventsUntil([this]() {
            return WorkerManagerProbe_->PoisonCount > 0;
        });

        UNIT_ASSERT(GetOnlyWorker().GetStopping());
        UNIT_ASSERT_VALUES_EQUAL(1U, WorkerManagerProbe_->PoisonCount);
    }

    void TestStopFilterExpiresAfterRequestedDuration() {
        BecomeLeader();
        SendJobStop(TDuration::Seconds(30));
        Runtime_->AdvanceCurrentTime(TDuration::Seconds(31));

        RegisterWorker(GwmNodeId_ + 1);

        UNIT_ASSERT(!GetOnlyWorker().GetStopping());
    }

    void TestStopFilterDurationIsCapped() {
        BecomeLeader();
        SendJobStop(TDuration::Hours(1));
        Runtime_->AdvanceCurrentTime(TDuration::Minutes(10) + TDuration::Seconds(1));

        RegisterWorker(GwmNodeId_ + 1);

        UNIT_ASSERT(!GetOnlyWorker().GetStopping());
    }

    void TestNegativeStopFilterDurationIsRejected() {
        BecomeLeader();
        const auto response = SendJobStop(-1);

        RegisterWorker(GwmNodeId_ + 1);

        UNIT_ASSERT(response->Get()->Record.GetError().Contains("-1 seconds"));
        UNIT_ASSERT(!response->Get()->Record.GetRetryable());
        UNIT_ASSERT(!GetOnlyWorker().GetStopping());
    }

    void TestZeroStopFilterDurationUsesLegacyTtl() {
        BecomeLeader();
        SendJobStop(TDuration::Zero());
        Runtime_->AdvanceCurrentTime(TDuration::Minutes(9));

        RegisterWorker(GwmNodeId_ + 1);

        UNIT_ASSERT(GetOnlyWorker().GetStopping());
    }

    void TestZeroStopFilterDurationExpiresAfterLegacyTtl() {
        BecomeLeader();
        SendJobStop(TDuration::Zero());
        Runtime_->AdvanceCurrentTime(TDuration::Minutes(10) + TDuration::Seconds(1));

        RegisterWorker(GwmNodeId_ + 1);

        UNIT_ASSERT(!GetOnlyWorker().GetStopping());
    }

private:
    TString MakeLeaderAttributes(
        ui32 leaderNodeId,
        const TString& host,
        const TString& port) const
    {
        auto attributes =
            NYT::BuildYsonNodeFluently()
                .BeginMap()
                    .Item(NCommonAttrs::ACTOR_NODEID_ATTR).Value(leaderNodeId)
                    .Item(NCommonAttrs::HOSTNAME_ATTR).Value(host)
                    .Item(NCommonAttrs::GRPCPORT_ATTR).Value(port)
                .EndMap();
        return NYT::NodeToYsonString(attributes);
    }

    void PumpEventsUntil(const std::function<bool()>& done) {
        if (done()) {
            return;
        }
        NActors::TDispatchOptions options;
        options.CustomFinalCondition = [&done]() {
            return done();
        };
        Runtime_->DispatchEvents(options);
    }

    void WaitForGwmResponse() {
        const auto sender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, new TEvGetMasterRequest()));
        Runtime_->GrabEdgeEvent<TEvGetMasterResponse>(sender);
    }

    void SettleWorkerManagerEvents() {
        const auto sender = Runtime_->AllocateEdgeActor();
        Runtime_->Schedule(
            new IEventHandle(sender, TActorId(), new TEvents::TEvWakeup()),
            TDuration::Seconds(1));
        Runtime_->GrabEdgeEvent<TEvents::TEvWakeup>(sender);
    }

    void BecomeLeader() {
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            TActorId(),
            new TEvBecomeLeader(1, "1", MakeLeaderAttributes(GwmNodeId_, "localhost", "1"))));
        WaitForGwmResponse();
    }

    void BecomeFollower(
        const TString& host,
        const TString& port,
        ui32 leaderNodeId)
    {
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            TActorId(),
            new TEvBecomeFollower(MakeLeaderAttributes(leaderNodeId, host, port))));
        WaitForGwmResponse();
    }

    void SendShutdownCookie() {
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            TActorId(),
            new TEvBecomeFollower(),
            /*flag=*/0,
            /*cookie=*/1));
        PumpEventsUntil([this]() {
            return LockProbe_->BecomeFollowerCount > 0;
        });
    }

    void RegisterWorker(ui32 workerNodeId, int runningWorkers = 1, const TString& revision = GetProgramHash()) {
        Yql::DqsProto::RegisterNodeRequest req;
        req.SetCapabilities(Yql::DqsProto::RegisterNodeRequest::ECAP_RUNEXE);
        req.SetNodeId(workerNodeId);
        req.SetPort(1);
        req.SetRole("worker_node");
        req.SetAddress("Address");
        req.SetRevision(revision);
        req.SetRunningWorkers(runningWorkers);
        req.SetClusterName("plato");
        req.MutableKnownNodes()->Add(GwmNodeId_);
        req.MutableKnownNodes()->Add(workerNodeId);
        req.MutableGuid()->SetDw0(1);
        req.MutableGuid()->SetDw1(1);
        req.MutableGuid()->SetDw2(1);
        req.MutableGuid()->SetDw3(workerNodeId);

        const auto sender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, new TEvRegisterNode(req)));
        Runtime_->GrabEdgeEvent<TEvRegisterNodeResponse>(sender);
    }

    TEvJobStopResponse::TPtr SendJobStop(TDuration duration, bool force = false) {
        return SendJobStop(static_cast<i64>(duration.Seconds()), force);
    }

    TEvJobStopResponse::TPtr SendJobStop(i64 durationSeconds, bool force = false, const TString& revision = "new-revision") {
        Yql::DqsProto::JobStopRequest request;
        request.SetRevision(revision);
        request.SetNegativeRevision(true);
        request.SetClusterName("plato");
        request.SetTtlSeconds(durationSeconds);
        request.SetForce(force);

        const auto sender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, new TEvJobStop(request)));
        return Runtime_->GrabEdgeEvent<TEvJobStopResponse>(sender);
    }

    Yql::DqsProto::ClusterStatusResponse::TWorker GetOnlyWorker() {
        const auto sender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, new TEvClusterStatus()));
        const auto response = Runtime_->GrabEdgeEvent<TEvClusterStatusResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(1, response->Get()->Record.GetResponse().WorkerSize());
        return response->Get()->Record.GetResponse().GetWorker(0);
    }

    TActorId SendAllocateRequestAsync() {
        const auto sender = Runtime_->AllocateEdgeActor();
        auto request = MakeHolder<TEvAllocateWorkersRequest>(1, "user");
        request->Record.SetTraceId("trace");
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, request.Release()));
        return sender;
    }

    TEvAllocateWorkersResponse::TPtr SendAllocateRequest() {
        const auto sender = SendAllocateRequestAsync();
        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvTick()));
        return Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender);
    }

    TEvGetMasterResponse::TPtr SendGetMasterRequest() {
        const auto sender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            sender,
            new TEvGetMasterRequest()));
        return Runtime_->GrabEdgeEvent<TEvGetMasterResponse>(sender);
    }

private:
    TIntrusivePtr<TLockProbe> LockProbe_;
    TIntrusivePtr<TWorkerManagerProbeState> WorkerManagerProbe_;
    ICoordinationHelper::TPtr CoordinationHelper_;
    THolder<NActors::TTestActorRuntimeBase> Runtime_;
    TActorId GwmActorId_;
    ui32 GwmNodeId_ = 0;
    ui32 WorkerNodeId_ = 0;
};

class TGlobalWorkerManagerForwardedExeFileTest: public TTestBase {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerForwardedExeFileTest);
    UNIT_TEST(TestForwardedRequestWithExeFileIsForwardedNotRejected)
    UNIT_TEST(TestFollowerAllocateCounters)
    UNIT_TEST_SUITE_END();

    void SetUp() override {
        InitTestLogger();

        LockProbe_ = MakeIntrusive<TLockProbe>();
        Runtime_.Reset(new NActors::TTestActorRuntimeBase(2, false));
        FollowerNodeId_ = Runtime_->GetNodeId(0);
        LeaderNodeId_ = Runtime_->GetNodeId(1);

        const auto nameserverTable = MakeNameserverTable(*Runtime_);
        Runtime_->AddLocalService(
            GetNameserviceActorId(),
            TActorSetupCmd(NYql::NDqs::CreateDynamicNameserver(nameserverTable), TMailboxType::Simple, 0),
            0);
        Runtime_->AddLocalService(
            GetNameserviceActorId(),
            TActorSetupCmd(NYql::NDqs::CreateDynamicNameserver(nameserverTable), TMailboxType::Simple, 0),
            1);

        auto testCoordinationHelper = MakeIntrusive<TTestCoordinationHelper>(FollowerNodeId_, LockProbe_);
        CoordinationHelper_ = testCoordinationHelper;
        Sensors_ = MakeIntrusive<TSensorsGroup>();

        CaptureTarget_ = std::make_shared<TActorId>();
        Runtime_->AddLocalService(
            MakeWorkerManagerActorID(LeaderNodeId_),
            TActorSetupCmd{new TForwardCapture(CaptureTarget_), TMailboxType::Simple, 0},
            1);

        Runtime_->Initialize();

        GwmActorId_ = Runtime_->Register(CreateGlobalWorkerManager(
            CoordinationHelper_,
            {},
            CreateMetricsRegistry(Sensors_),
            NProto::TDqConfig::TScheduler()));

        CaptureEdge_ = Runtime_->AllocateEdgeActor(1);
        *CaptureTarget_ = CaptureEdge_;

        NActors::TDispatchOptions options;
        options.CustomFinalCondition = [&testCoordinationHelper]() {
            return testCoordinationHelper->CreateLockCalls > 0;
        };
        Runtime_->DispatchEvents(options);

        auto attributes =
            NYT::BuildYsonNodeFluently()
                .BeginMap()
                    .Item(NCommonAttrs::ACTOR_NODEID_ATTR).Value(LeaderNodeId_)
                    .Item(NCommonAttrs::HOSTNAME_ATTR).Value("localhost")
                    .Item(NCommonAttrs::GRPCPORT_ATTR).Value("1")
                    .Item(NCommonAttrs::REVISION_ATTR).Value("leader-revision")
                .EndMap();
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            TActorId(),
            new TEvBecomeFollower(NYT::NodeToYsonString(attributes))));

        const auto masterSender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, masterSender, new TEvGetMasterRequest()));
        Runtime_->GrabEdgeEvent<TEvGetMasterResponse>(masterSender);
    }

    void TearDown() override {
        Runtime_.Reset();
    }

    void TestForwardedRequestWithExeFileIsForwardedNotRejected() {
        const auto sender = Runtime_->AllocateEdgeActor();
        auto request = MakeHolder<TEvAllocateWorkersRequest>(1, "user");
        request->Record.SetIsForwarded(true);
        auto* file = request->Record.AddFiles();
        file->SetObjectType(Yql::DqsProto::TFile::EEXE_FILE);
        file->SetName("dq_vanilla_job.lite");
        file->SetObjectId("exe-object-id");
        request->Record.SetUploadPrefix("//client/resources");
        request->Record.SetUploadClusterAddress("client-cluster.yt");

        Runtime_->Send(new IEventHandle(GwmActorId_, sender, request.Release()));

        // The request must reach the (believed) leader instead of being rejected.
        const auto forwarded = Runtime_->GrabEdgeEvent<TEvAllocateWorkersRequest>(CaptureEdge_);
        const auto& files = forwarded->Get()->Record.GetFiles();
        UNIT_ASSERT_VALUES_EQUAL(1, files.size());
        UNIT_ASSERT(files.begin()->GetObjectType() == Yql::DqsProto::TFile::EEXE_FILE);
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Get()->Record.GetUploadPrefix(), "//client/resources");
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Get()->Record.GetUploadClusterAddress(), "client-cluster.yt");
    }

    void TestFollowerAllocateCounters() {
        auto requestCounters = Sensors_
            ->GetSubgroup("counters", "gwm")
            ->GetSubgroup("component", "requests");
        auto withExeFileCounter = requestCounters->FindCounter("AllocateWorkersWithExeFile");
        auto withoutExeFileCounter = requestCounters->FindCounter("AllocateWorkersWithoutExeFile");

        UNIT_ASSERT(withExeFileCounter);
        UNIT_ASSERT(withoutExeFileCounter);
        UNIT_ASSERT(withExeFileCounter->ForDerivative());
        UNIT_ASSERT(withoutExeFileCounter->ForDerivative());
        UNIT_ASSERT_VALUES_EQUAL(0, withExeFileCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, withoutExeFileCounter->Val());

        const auto withExeFileSender = Runtime_->AllocateEdgeActor();
        auto withExeFileRequest = MakeHolder<TEvAllocateWorkersRequest>(1, "user");
        withExeFileRequest->Record.SetIsForwarded(true);
        auto* exeFile = withExeFileRequest->Record.AddFiles();
        exeFile->SetObjectType(Yql::DqsProto::TFile::EEXE_FILE);
        exeFile->SetName("dq_vanilla_job.lite");
        exeFile->SetObjectId("exe-object-id");
        Runtime_->Send(new IEventHandle(GwmActorId_, withExeFileSender, withExeFileRequest.Release()));
        Runtime_->GrabEdgeEvent<TEvAllocateWorkersRequest>(CaptureEdge_);

        for (const bool isForwarded : {false, true}) {
            const auto withoutExeFileSender = Runtime_->AllocateEdgeActor();
            auto withoutExeFileRequest = MakeHolder<TEvAllocateWorkersRequest>(1, "user");
            withoutExeFileRequest->Record.SetIsForwarded(isForwarded);
            Runtime_->Send(new IEventHandle(GwmActorId_, withoutExeFileSender, withoutExeFileRequest.Release()));
            const auto forwarded = Runtime_->GrabEdgeEvent<TEvAllocateWorkersRequest>(CaptureEdge_);
            UNIT_ASSERT(forwarded->Get()->Record.GetIsForwarded());
            UNIT_ASSERT_VALUES_EQUAL(0, forwarded->Get()->Record.FilesSize());
        }

        // Failed uploads must not affect either counter.
        const auto uploadErrorSender = Runtime_->AllocateEdgeActor();
        auto uploadErrorRequest = MakeHolder<TEvAllocateWorkersRequest>(1, "user");
        auto* missingFile = uploadErrorRequest->Record.AddFiles();
        missingFile->SetLocalPath("/no/such/file");
        missingFile->SetObjectId("missing-file-id");
        missingFile->SetName("missing");
        missingFile->SetObjectType(Yql::DqsProto::TFile::EUDF_FILE);
        Runtime_->Send(new IEventHandle(GwmActorId_, uploadErrorSender, uploadErrorRequest.Release()));
        Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(uploadErrorSender);

        UNIT_ASSERT_VALUES_EQUAL(1, withExeFileCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(2, withoutExeFileCounter->Val());
    }

private:
    TIntrusivePtr<TLockProbe> LockProbe_;
    ICoordinationHelper::TPtr CoordinationHelper_;
    THolder<NActors::TTestActorRuntimeBase> Runtime_;
    TIntrusivePtr<TSensorsGroup> Sensors_;
    TActorId GwmActorId_;
    TActorId CaptureEdge_;
    std::shared_ptr<TActorId> CaptureTarget_;
    ui32 FollowerNodeId_ = 0;
    ui32 LeaderNodeId_ = 0;
};

class TGlobalWorkerManagerQueueProcessingTest: public TTestBase {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerQueueProcessingTest);
    UNIT_TEST(TestProcessesReadyQueueInOneTick)
    UNIT_TEST(TestReachesReadyRequestAfterBlockedPrefix)
    UNIT_TEST(CountsWorkerLossAndNoWorkers)
    UNIT_TEST_SUITE_END();

    // Exceeds the removed 200-request per-tick cap, so one tick must drain the whole queue.
    static constexpr size_t QueuedRequests = 250;

    void SetUp() override {
        Runtime_.Reset(new NActors::TTestActorRuntimeBase(1, false));
        GwmNodeId_ = Runtime_->GetNodeId(0);
        NameserverTable_ = MakeNameserverTable(*Runtime_);
        InitializeGwm(CreateSchedulerConfig());
        RegisterWorker(/*withFile*/ false);
    }

    void InitializeGwm(
        const NProto::TDqConfig::TScheduler& schedulerConfig,
        TInstant initialTime = {})
    {
        Runtime_->AddLocalService(
            GetNameserviceActorId(),
            NActors::TActorSetupCmd(
                NYql::NDqs::CreateDynamicNameserver(NameserverTable_),
                NActors::TMailboxType::Simple,
                0));

        Coordinator_ = MakeIntrusive<TTestCoordinationHelper>(GwmNodeId_);
        Sensors_ = MakeIntrusive<TSensorsGroup>();

        Runtime_->Initialize();
        if (initialTime != TInstant::Zero()) {
            Runtime_->UpdateCurrentTime(initialTime);
        }
        GwmActorId_ = Runtime_->Register(CreateGlobalWorkerManager(
            Coordinator_,
            {},
            CreateMetricsRegistry(Sensors_),
            schedulerConfig));
        Runtime_->SetScheduledEventsSelectorFunc(NActors::TTestActorRuntimeBase::DroppingScheduledEventsSelector);

        NActors::TDispatchOptions bootOpts;
        bootOpts.FinalEvents.emplace_back(NActors::TEvents::TSystem::Bootstrap, 1);
        Runtime_->DispatchEvents(bootOpts);

        BecomeLeader();
    }

    void TearDown() override {
        Runtime_.Reset();
    }

    void TestProcessesReadyQueueInOneTick() {
        TVector<TActorId> senders;
        senders.reserve(QueuedRequests);

        for (size_t i = 0; i < QueuedRequests; ++i) {
            const auto sender = Runtime_->AllocateEdgeActor();
            Runtime_->Send(new IEventHandle(
                GwmActorId_,
                sender,
                MakeAllocateRequest(i).Release()));
            senders.push_back(sender);
        }

        UNIT_ASSERT_VALUES_EQUAL(QueuedRequests, GetWaitListSize());

        RegisterWorker(/*withFile=*/true);
        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvTick()));

        for (size_t i = 0; i < QueuedRequests; ++i) {
            auto resp = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(senders[i], TDuration::Seconds(5));
            UNIT_ASSERT_C(resp, "Expected allocation response " << i);
        }

        UNIT_ASSERT_VALUES_EQUAL(0u, GetWaitListSize());
    }

    void TestReachesReadyRequestAfterBlockedPrefix() {
        for (size_t i = 0; i < QueuedRequests; ++i) {
            const auto sender = Runtime_->AllocateEdgeActor();
            Runtime_->Send(new IEventHandle(
                GwmActorId_,
                sender,
                MakeAllocateRequest(i).Release()));
        }
        const auto readySender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            readySender,
            MakeAllocateRequest(QueuedRequests, "ready_file_id").Release()));

        UNIT_ASSERT_VALUES_EQUAL(QueuedRequests + 1, GetWaitListSize());

        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvTick()));

        auto resp = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(readySender, TDuration::Seconds(5));
        UNIT_ASSERT_C(resp, "Expected allocation response for ready request");
        UNIT_ASSERT_VALUES_EQUAL(QueuedRequests, GetWaitListSize());
    }

    void CountsWorkerLossAndNoWorkers() {
        // Clear the schedule left by worker registration before testing worker loss.
        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvTick()));
        UNIT_ASSERT_VALUES_EQUAL(0u, GetWaitListSize());

        const auto sender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            sender,
            MakeAllocateRequest(/*index*/ 0).Release()));
        UNIT_ASSERT_VALUES_EQUAL(1u, GetWaitListSize());

        RegisterWorker(/*withFile=*/ false, /*withUnrelatedFile=*/ false, /*withReadyFile=*/ true, /*zombie=*/ true);
        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvTick()));
        const auto waitingResponse = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender);
        UNIT_ASSERT(
            waitingResponse->Get()->Record.GetError().GetStatusCode() ==
            NYql::NDqProto::StatusIds::OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(
            "All DQ workers became unavailable while the operation was waiting",
            waitingResponse->Get()->Record.GetError().GetMessage());

        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            sender,
            MakeAllocateRequest(/*index*/ 1).Release()));
        const auto newResponse = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender);
        UNIT_ASSERT(
            newResponse->Get()->Record.GetError().GetStatusCode() ==
            NYql::NDqProto::StatusIds::OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(
            "No DQ workers are available to run the operation",
            newResponse->Get()->Record.GetError().GetMessage());

        const auto overloadCounters = Sensors_
            ->GetSubgroup("counters", "gwm")
            ->FindSubgroup("component", "overload");
        UNIT_ASSERT(overloadCounters);
        UNIT_ASSERT_VALUES_EQUAL(2, overloadCounters->FindCounter("Total")->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, overloadCounters->FindCounter("WorkersLost")->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, overloadCounters->FindCounter("NoWorkers")->Val());
    }

    void WaitingOperationLimits() {
        const auto sender = Runtime_->AllocateEdgeActor();

        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            sender,
            MakeAllocateRequest(/*index*/ 0, "file0_id", /*count*/ 2, "user").Release()));
        UNIT_ASSERT_VALUES_EQUAL(1u, GetWaitListSize());

        const auto perUserSender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            perUserSender,
            MakeAllocateRequest(/*index*/ 1, "file0_id", /*count*/ 2, "user").Release()));
        auto perUserResponse = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(perUserSender);
        UNIT_ASSERT(
            perUserResponse->Get()->Record.GetError().GetStatusCode() ==
            NYql::NDqProto::StatusIds::OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(
            "Too many dq operations: per-user queue limit reached (waiting: 1, limit: 1)",
            perUserResponse->Get()->Record.GetError().GetMessage());

        const auto globalSender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            globalSender,
            MakeAllocateRequest(/*index*/ 2, "file0_id", /*count*/ 2, "other-user").Release()));
        auto globalResponse = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(globalSender);
        UNIT_ASSERT(
            globalResponse->Get()->Record.GetError().GetStatusCode() ==
            NYql::NDqProto::StatusIds::OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(
            "Too many dq operations: global large-operation queue limit reached (waiting: 1, limit: 1)",
            globalResponse->Get()->Record.GetError().GetMessage());

        const auto gwmCounters = Sensors_->FindSubgroup("counters", "gwm");
        UNIT_ASSERT(gwmCounters);
        const auto overloadCounters = gwmCounters->FindSubgroup("component", "overload");
        UNIT_ASSERT(overloadCounters);
        UNIT_ASSERT_VALUES_EQUAL(2, overloadCounters->FindCounter("Total")->Val());
    }

protected:
    virtual NProto::TDqConfig::TScheduler CreateSchedulerConfig() const
    {
        return {};
    }

    TString MakeLeaderAttributes() const {
        return NYT::NodeToYsonString(
            NYT::BuildYsonNodeFluently()
                .BeginMap()
                    .Item(NCommonAttrs::ACTOR_NODEID_ATTR).Value(GwmNodeId_)
                    .Item(NCommonAttrs::HOSTNAME_ATTR).Value("localhost")
                    .Item(NCommonAttrs::GRPCPORT_ATTR).Value("1")
                    .Item(NCommonAttrs::REVISION_ATTR).Value(GetProgramHash())
                    .Item(NCommonAttrs::UPLOAD_EXECUTABLE_ATTR).Value("true")
                .EndMap());
    }

    void BecomeLeader() {
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            TActorId(),
            new TEvBecomeLeader(1, "1", MakeLeaderAttributes())));

        const TActorId statusSender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, statusSender, new TEvClusterStatus()));
        Runtime_->GrabEdgeEvent<TEvClusterStatusResponse>(statusSender);
    }

    void RegisterWorker(bool withFile = true, bool withUnrelatedFile = false, bool withReadyFile = true, bool zombie = false) {
        Yql::DqsProto::RegisterNodeRequest req;
        req.SetCapabilities(Yql::DqsProto::RegisterNodeRequest::ECAP_RUNEXE);
        req.SetNodeId(GwmNodeId_ + 1);
        req.SetPort(1);
        req.SetRole("worker_node");
        req.SetAddress("Address");
        req.SetRevision(GetProgramHash());
        req.SetRunningWorkers(0);
        req.SetCapacity(400);
        req.SetZombie(zombie);
        req.SetClusterName("plato");
        req.MutableKnownNodes()->Add(GwmNodeId_);
        req.MutableKnownNodes()->Add(GwmNodeId_ + 1);
        req.MutableGuid()->SetDw0(1);
        req.MutableGuid()->SetDw1(1);
        req.MutableGuid()->SetDw2(1);
        req.MutableGuid()->SetDw3(GwmNodeId_ + 1);
        if (withReadyFile) {
            req.AddFilesOnNode()->SetObjectId("ready_file_id");
        }
        if (withFile) {
            req.AddFilesOnNode()->SetObjectId("file0_id");
        }
        if (withUnrelatedFile) {
            req.AddFilesOnNode()->SetObjectId("unrelated_file_id");
        }

        const TActorId sender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, new TEvRegisterNode(req)));
        Runtime_->GrabEdgeEvent<TEvRegisterNodeResponse>(sender);
    }

    THolder<TEvAllocateWorkersRequest> MakeAllocateRequest(
        size_t index,
        const TString& objectId = "file0_id",
        ui32 count = 1,
        const TString& user = "user") const
    {
        auto request = MakeHolder<TEvAllocateWorkersRequest>(count, user);
        request->Record.SetTraceId("trace-" + ToString(index));
        request->Record.SetCreateComputeActor(false);
        if (objectId.empty()) {
            return request;
        }

        Yql::DqsProto::TFile file;
        file.SetObjectId(objectId);
        file.SetLocalPath(ResourceFile_.Name());
        *request->Record.AddFiles() = file;

        Yql::DqsProto::TWorkerFilter filter;
        *filter.AddFile() = file;
        for (ui32 i = 0; i < count; ++i) {
            *request->Record.AddWorkerFilterPerTask() = filter;
        }

        return request;
    }

    size_t GetWaitListSize() {
        const TActorId statusSender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, statusSender, new TEvClusterStatus()));
        auto resp = Runtime_->GrabEdgeEvent<TEvClusterStatusResponse>(statusSender, TDuration::Seconds(5));
        UNIT_ASSERT_C(resp, "TEvClusterStatusResponse timeout");
        return resp->Get()->Record.GetResponse().WaitListSize();
    }

protected:
    TIntrusivePtr<TTestCoordinationHelper> Coordinator_;
    TIntrusivePtr<TSensorsGroup> Sensors_;
    TIntrusivePtr<NActors::TTableNameserverSetup> NameserverTable_;
    THolder<NActors::TTestActorRuntimeBase> Runtime_;
    TActorId GwmActorId_;
    ui32 GwmNodeId_ = 0;
    TTempFileHandle ResourceFile_;
};

class TGlobalWorkerManagerTimeoutProgressTest: public TGlobalWorkerManagerQueueProcessingTest {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerTimeoutProgressTest);
    UNIT_TEST(WorkerUpdatesDoNotPostponeTimeout)
    UNIT_TEST(WorkerUpdatesDoNotTimeoutFileWait)
    UNIT_TEST(TimeoutUnblocksQueuedRequests)
    UNIT_TEST_SUITE_END();

    void SetUp() override {
        Runtime_.Reset(new NActors::TTestActorRuntimeBase(1, false));
        GwmNodeId_ = Runtime_->GetNodeId(0);

        NameserverTable_ = new NActors::TTableNameserverSetup();
        for (ui32 index = 0; index < 2; ++index) {
            NameserverTable_->StaticNodeTable[GwmNodeId_ + index] =
                std::make_pair(ToString(index), index);
        }
        NProto::TDqConfig::TScheduler schedulerConfig;
        schedulerConfig.SetKeepReserveForLiteralRequests(false);
        InitializeGwm(schedulerConfig, TInstant::Seconds(1));
        RegisterWorker(/*withFile*/ false);
    }

    void TimeoutUnblocksQueuedRequests()
    {
        OccupyWorker(/*count*/ 396);
        const auto smallSenders = SendQueuedRequests(4, 0, /*withFile*/ false);
        const auto largeSender = Runtime_->AllocateEdgeActor();
        auto request = MakeAllocateRequest(/*index*/ 4, /*objectId*/ "", /*count*/ 4, "large");
        request->Record.SetAllocationTimeoutMs(1000);
        Runtime_->Send(new IEventHandle(GwmActorId_, largeSender, request.Release()));
        RunGwmTick();

        Runtime_->AdvanceCurrentTime(TDuration::Seconds(1));
        RunGwmTick();
        AssertAllocationTimeout(largeSender);
        RunGwmTick();

        for (const auto& sender : smallSenders) {
            AssertAllocation(sender);
        }
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetClusterStatus().GetRunningRequests(), 400);
    }

    void WorkerUpdatesDoNotPostponeTimeout()
    {
        OccupyWorker();
        const auto senders = SendQueuedRequests(
            3, 500, /*withFile*/ true);
        for (size_t tick = 0; tick < 8; ++tick) {
            RegisterWorker(/*withFile*/ tick % 2 == 0, /*withUnrelatedFile*/ tick % 2 != 0);
            RunGwmTick();
            Runtime_->AdvanceCurrentTime(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 0);
        for (const auto& sender : senders) {
            AssertAllocationTimeout(sender);
        }
    }

    void WorkerUpdatesDoNotTimeoutFileWait()
    {
        constexpr size_t requestCount = 3;
        SendQueuedRequests(requestCount, 100, /*withFile*/ true);
        for (size_t tick = 0; tick < 8; ++tick) {
            RegisterWorker(/*withFile*/ false, /*withUnrelatedFile*/ tick % 2 != 0);
            RunGwmTick();
            Runtime_->AdvanceCurrentTime(TDuration::MilliSeconds(100));
        }
        const auto status = GetClusterStatus();
        UNIT_ASSERT_VALUES_EQUAL(status.WaitListSize(), requestCount);
        for (const auto& waitInfo : status.GetWaitList()) {
            UNIT_ASSERT_VALUES_EQUAL(waitInfo.GetWaitState(), "NotAllocatedUnclassified");
            UNIT_ASSERT_VALUES_EQUAL(waitInfo.GetAllocationTimeoutElapsedMs(), 0);
        }
    }

private:
    void RegisterWorker(bool withFile = true, bool withUnrelatedFile = false) {
        TGlobalWorkerManagerQueueProcessingTest::RegisterWorker(
            withFile, withUnrelatedFile, /*withReadyFile*/ false);
    }

    TVector<TActorId> SendQueuedRequests(
        size_t requestCount,
        ui64 allocationTimeoutMs,
        bool withFile)
    {
        TVector<TActorId> senders;
        senders.reserve(requestCount);
        for (size_t index = 0; index < requestCount; ++index) {
            const auto sender = Runtime_->AllocateEdgeActor();
            auto request = MakeAllocateRequest(index, withFile ? "file0_id" : "");
            request->Record.SetAllocationTimeoutMs(allocationTimeoutMs);
            Runtime_->Send(new IEventHandle(GwmActorId_, sender, request.Release()));
            senders.push_back(sender);
        }
        return senders;
    }

    std::pair<TActorId, TEvAllocateWorkersResponse::TPtr> OccupyWorker(ui32 count = 400) {
        const auto sender = Runtime_->AllocateEdgeActor();
        auto request = MakeHolder<TEvAllocateWorkersRequest>(count, "occupied");
        request->Record.SetTraceId("occupied");
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, request.Release()));
        RunGwmTick();

        auto response = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender);
        UNIT_ASSERT(response->Get()->Record.HasNodes());
        return {sender, response};
    }

    void RunGwmTick() {
        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvTick()));
    }

    Yql::DqsProto::ClusterStatusResponse GetClusterStatus() {
        const auto sender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, new TEvClusterStatus()));
        const auto response = Runtime_->GrabEdgeEvent<TEvClusterStatusResponse>(
            sender,
            TDuration::Seconds(5));
        UNIT_ASSERT_C(response, "TEvClusterStatusResponse timeout");
        return response->Get()->Record.GetResponse();
    }

    void AssertAllocation(const TActorId& sender) {
        const auto response = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(
            sender,
            TDuration::Seconds(5));
        UNIT_ASSERT_C(response, "Expected allocation response");
        UNIT_ASSERT(response->Get()->Record.HasNodes());
    }

    void AssertAllocationTimeout(const TActorId& sender) {
        const auto response = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(
            sender,
            TDuration::Seconds(5));
        UNIT_ASSERT_C(response, "Expected allocation timeout");
        UNIT_ASSERT(
            response->Get()->Record.GetError().GetAllocationErrorReason()
            == NDqProto::ALLOCATION_TIMEOUT);
    }
};

class TGlobalWorkerManagerQueueLimitsTest
    : public TGlobalWorkerManagerQueueProcessingTest
{
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerQueueLimitsTest);
    UNIT_TEST(WaitingOperationLimits)
    UNIT_TEST_SUITE_END();

protected:
    NProto::TDqConfig::TScheduler CreateSchedulerConfig() const override
    {
        NProto::TDqConfig::TScheduler config;
        config.SetMaxOperations(1);
        config.SetMaxOperationsPerUser(1);
        return config;
    }
};

class TGlobalWorkerManagerRuntimeFixture: public TTestBase {
protected:
    void TearDown() override {
        Runtime_.Reset();
    }

    void Initialize(
        const NProto::TDqConfig::TScheduler& schedulerConfig,
        TVector<TResourceManagerOptions> backendOptions = {},
        TGlobalWorkerManagerSchedulingOptions schedulingOptions = {})
    {
        Runtime_.Reset(new NActors::TTestActorRuntimeBase(2, false));
        GwmNodeId_ = Runtime_->GetNodeId(0);

        NameserverTable_ = MakeNameserverTable(*Runtime_);
        for (ui32 nodeIndex = 0; nodeIndex < 2; ++nodeIndex) {
            Runtime_->AddLocalService(
                GetNameserviceActorId(),
                NActors::TActorSetupCmd(
                    NYql::NDqs::CreateDynamicNameserver(NameserverTable_),
                    NActors::TMailboxType::Simple,
                    0),
                nodeIndex);
        }

        Coordinator_ = MakeIntrusive<TTestCoordinationHelper>(GwmNodeId_);
        Sensors_ = new TSensorsGroup();

        Runtime_->Initialize();
        GwmActorId_ = Runtime_->Register(CreateGlobalWorkerManager(
            Coordinator_,
            backendOptions,
            CreateMetricsRegistry(Sensors_),
            schedulerConfig,
            TDuration::Seconds(60),
            {},
            std::move(schedulingOptions)));
        Runtime_->SetScheduledEventsSelectorFunc(NActors::TTestActorRuntimeBase::DroppingScheduledEventsSelector);

        NActors::TDispatchOptions bootOpts;
        bootOpts.FinalEvents.emplace_back(NActors::TEvents::TSystem::Bootstrap, 1);
        Runtime_->DispatchEvents(bootOpts);
        BecomeLeader();
    }

    TString MakeLeaderAttributes(ui32 leaderNodeId) const {
        return NYT::NodeToYsonString(
            NYT::BuildYsonNodeFluently()
                .BeginMap()
                    .Item(NCommonAttrs::ACTOR_NODEID_ATTR).Value(leaderNodeId)
                    .Item(NCommonAttrs::HOSTNAME_ATTR).Value("localhost")
                    .Item(NCommonAttrs::GRPCPORT_ATTR).Value("1")
                    .Item(NCommonAttrs::REVISION_ATTR).Value(GetProgramHash())
                    .Item(NCommonAttrs::UPLOAD_EXECUTABLE_ATTR).Value("true")
                .EndMap());
    }

    void BecomeLeader(ui32 epoch = 1) {
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            TActorId(),
            new TEvBecomeLeader(epoch, "1", MakeLeaderAttributes(GwmNodeId_))));

        const TActorId statusSender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, statusSender, new TEvClusterStatus()));
        Runtime_->GrabEdgeEvent<TEvClusterStatusResponse>(statusSender);
    }

    TString RegisterWorker(
        ui32 workerNodeId,
        ui32 guidSuffix,
        const TString& clusterName = "plato",
        ui32 capacity = 5,
        ui32 runningWorkers = 0,
        bool withFile = false)
    {
        Yql::DqsProto::RegisterNodeRequest req;
        req.SetCapabilities(Yql::DqsProto::RegisterNodeRequest::ECAP_RUNEXE);
        req.SetNodeId(workerNodeId);
        req.SetPort(1);
        req.SetRole("worker_node");
        req.SetAddress("Address");
        req.SetRevision(GetProgramHash());
        req.SetRunningWorkers(runningWorkers);
        req.SetCapacity(capacity);
        req.SetClusterName(clusterName);
        req.MutableKnownNodes()->Add(GwmNodeId_);
        req.MutableKnownNodes()->Add(workerNodeId);
        req.MutableGuid()->SetDw0(1);
        req.MutableGuid()->SetDw1(1);
        req.MutableGuid()->SetDw2(1);
        req.MutableGuid()->SetDw3(guidSuffix);
        if (withFile) {
            req.AddFilesOnNode()->SetObjectId("file0_id");
        }

        const TActorId sender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, new TEvRegisterNode(req)));
        Runtime_->GrabEdgeEvent<TEvRegisterNodeResponse>(sender);
        return GetGuidAsString(NYql::NDqs::NExecutionHelpers::GuidFromProto(req.GetGuid()));
    }

    size_t GetWaitListSize() {
        const TActorId statusSender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, statusSender, new TEvClusterStatus()));
        auto resp = Runtime_->GrabEdgeEvent<TEvClusterStatusResponse>(statusSender, TDuration::Seconds(5));
        UNIT_ASSERT_C(resp, "TEvClusterStatusResponse timeout");
        return resp->Get()->Record.GetResponse().WaitListSize();
    }

protected:
    TIntrusivePtr<TTestCoordinationHelper> Coordinator_;
    TIntrusivePtr<NActors::TTableNameserverSetup> NameserverTable_;
    TIntrusivePtr<TSensorsGroup> Sensors_;
    THolder<NActors::TTestActorRuntimeBase> Runtime_;
    TActorId GwmActorId_;
    ui32 GwmNodeId_ = 0;
};

class TGlobalWorkerManagerAllocationValidationTest: public TGlobalWorkerManagerRuntimeFixture {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerAllocationValidationTest);
    UNIT_TEST(TestZeroCountAllocationRejected)
    UNIT_TEST_SUITE_END();

    void SetUp() override {
        Initialize({});
        RegisterWorker(GwmNodeId_ + 1, 1, "plato", 400);
    }

    void TestZeroCountAllocationRejected() {
        const TActorId sender = Runtime_->AllocateEdgeActor();
        auto request = MakeHolder<TEvAllocateWorkersRequest>(0, "user");
        request->Record.SetTraceId("zero-count");
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, request.Release()));

        const auto response = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(
            sender,
            TDuration::Seconds(5));
        UNIT_ASSERT_C(response, "Zero-count allocation response timeout");
        UNIT_ASSERT(
            response->Get()->Record.GetError().GetStatusCode() ==
            NYql::NDqProto::StatusIds::BAD_REQUEST);
        UNIT_ASSERT(response->Get()->Record.GetError().GetMessage().Contains("count must be positive"));
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 0u);

        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            sender,
            new TEvAllocateWorkersRequest(1, "user")));
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 1u);
    }
};

class TGlobalWorkerManagerHardReserveTest: public TGlobalWorkerManagerRuntimeFixture {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerHardReserveTest);
    UNIT_TEST(TestHardReserveLifecycle)
    UNIT_TEST(TestHardReserveLifecycleWithEmptyUploader)
    UNIT_TEST(TestLeaderTransitionResetsCurrentEpochAccounting)
    UNIT_TEST(TestCapacityShrinkKeepsLargeAccounting)
    UNIT_TEST(TestExplicitZeroDisablesHardReserve)
    UNIT_TEST(TestIndependentClusterReserves)
    UNIT_TEST(TestGraphLimitUsesConfiguredClusterReserves)
    UNIT_TEST_SUITE_END();

    void SetUp() override {
        Initialize({MakeBackend("plato", 20)});
    }

    void TestHardReserveLifecycle() {
        CheckHardReserveLifecycle();
    }

    void TestHardReserveLifecycleWithEmptyUploader() {
        Initialize({}, {
            .LiteralHardReserve = TLiteralRequestsHardReserveSettings({MakeBackend("plato", 20)}),
        });
        CheckHardReserveLifecycle();
    }

    void CheckHardReserveLifecycle() {
        const auto largeSender = Runtime_->AllocateEdgeActor(1);
        auto largeResponse = Allocate(7, largeSender, "large-7");
        const ui64 largeResourceId = largeResponse->Get()->Record.GetNodes().GetResourceId();

        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 7);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveEffectiveSlots"), 2);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveLargeSlotsLimit"), 8);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveLargeSlotsHeadroom"), 1);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveProtectedFreeSlots"), 2);

        const auto blockedLargeSender = Runtime_->AllocateEdgeActor(1);
        auto blockedRequest = MakeAllocation(2, "blocked-large-2");
        blockedRequest->Record.SetAllocationTimeoutMs(1000);
        Runtime_->Send(new IEventHandle(
            GwmActorId_, blockedLargeSender, blockedRequest.Release()));
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 1);

        // The reserve alone must not start the physical-shortage timeout.
        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvTick()));
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 1);
        Runtime_->AdvanceCurrentTime(TDuration::Seconds(2));
        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvTick()));
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 1);

        const auto literalSender = Runtime_->AllocateEdgeActor();
        Allocate(1, literalSender, "literal-1");
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveProtectedFreeSlots"), 1);

        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            largeSender,
            new TEvFreeWorkersNotify(largeResourceId)));
        GetWaitListSize();
        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvTick()));

        auto resumedLargeResponse = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(
            blockedLargeSender,
            TDuration::Seconds(5));
        UNIT_ASSERT_C(resumedLargeResponse, "Blocked large request must resume after large allocation release");
        UNIT_ASSERT_VALUES_EQUAL(resumedLargeResponse->Get()->Record.GetNodes().WorkerSize(), 2);
        GetWaitListSize();
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 2);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveLargeSlotsHeadroom"), 6);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveDeficit"), 0);

        // A late duplicate release must not change accounting for the resumed request.
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            largeSender,
            new TEvFreeWorkersNotify(largeResourceId)));
        GetWaitListSize();
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 2);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveLargeSlotsHeadroom"), 6);

        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            GwmActorId_,
            new TEvInterconnect::TEvNodeDisconnected(blockedLargeSender.NodeId())));
        GetWaitListSize();
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 0);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveLargeSlotsHeadroom"), 8);
    }

    void TestLeaderTransitionResetsCurrentEpochAccounting() {
        const auto largeSender = Runtime_->AllocateEdgeActor();
        const auto oldResponse = Allocate(8, largeSender, "large-before-leader-transition");
        const ui64 oldResourceId = oldResponse->Get()->Record.GetNodes().GetResourceId();
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 8);

        BecomeFollower();
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 0);

        BecomeLeader(2);
        RegisterWorker(GwmNodeId_ + 1, 1, "plato", 5, 4);
        RegisterWorker(GwmNodeId_ + 2, 2, "plato", 5, 4);
        GetWaitListSize();

        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 0);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveLargeSlotsHeadroom"), 8);

        const auto newEpochLargeSender = Runtime_->AllocateEdgeActor();
        const auto newResponse = Allocate(8, newEpochLargeSender, "large-after-leader-transition");
        const ui64 newResourceId = newResponse->Get()->Record.GetNodes().GetResourceId();
        UNIT_ASSERT(oldResourceId != newResourceId);
        Runtime_->Send(new IEventHandle(GwmActorId_, largeSender, new TEvFreeWorkersNotify(oldResourceId)));
        GetWaitListSize();
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 8);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveLargeSlotsHeadroom"), 0);

        const auto literalSender = Runtime_->AllocateEdgeActor();
        Allocate(1, literalSender, "literal-after-leader-transition");
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 0);

        Runtime_->Send(new IEventHandle(GwmActorId_, newEpochLargeSender, new TEvFreeWorkersNotify(newResourceId)));
        GetWaitListSize();
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 0);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveLargeSlotsHeadroom"), 8);
    }

    void TestCapacityShrinkKeepsLargeAccounting() {
        const auto largeSender = Runtime_->AllocateEdgeActor();
        Allocate(8, largeSender, "large-before-shrink");

        Yql::DqsProto::JobStopRequest stopRequest;
        stopRequest.SetWorkerId(WorkerId1_);
        stopRequest.SetForce(true);
        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvJobStop(stopRequest)));
        GetWaitListSize();

        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 8);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveEffectiveSlots"), 1);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveDeficit"), 4);

        const auto blockedLargeSender = Runtime_->AllocateEdgeActor();
        SendAllocation(2, blockedLargeSender, "large-after-shrink");
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 1);

        const auto literalSender = Runtime_->AllocateEdgeActor();
        Allocate(1, literalSender, "literal-after-shrink");
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 8);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveDeficit"), 4);
    }

    void TestExplicitZeroDisablesHardReserve() {
        Initialize({MakeBackend("plato", 0, 0)});

        const auto sender = Runtime_->AllocateEdgeActor();
        Allocate(10, sender, "explicit-zero-large");
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveConfiguredClusters"), 0);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveEffectiveSlots"), 0);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 0);
    }

    void TestIndependentClusterReserves() {
        Initialize({
            MakeBackend("plato", 20, 3),
            MakeBackend("arnold", 50, 1),
        });
        RegisterWorker(GwmNodeId_ + 3, 3, "arnold");
        RegisterWorker(GwmNodeId_ + 4, 4, "arnold");
        RegisterWorker(GwmNodeId_ + 5, 5, "unconfigured");
        GetWaitListSize();

        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveConfiguredClusters"), 2);
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveEffectiveSlots"), 8);
        UNIT_ASSERT_VALUES_EQUAL(ClusterMetric("plato", "LiteralHardReserveEffectiveSlots"), 3);
        UNIT_ASSERT_VALUES_EQUAL(ClusterMetric("arnold", "LiteralHardReserveEffectiveSlots"), 5);

        const auto platoLargeSender = Runtime_->AllocateEdgeActor();
        Allocate(7, platoLargeSender, "plato-large-7", {"plato", "plato", "plato", "plato", "plato", "plato", "plato"});

        const auto blockedPlatoSender = Runtime_->AllocateEdgeActor();
        SendAllocation(2, blockedPlatoSender, "blocked-plato-2", {"plato", "plato"});
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 1);

        const auto arnoldLargeSender = Runtime_->AllocateEdgeActor();
        Allocate(2, arnoldLargeSender, "arnold-large-2", {"arnold", "arnold"});
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 1);

        const auto platoLiteralSender = Runtime_->AllocateEdgeActor();
        Allocate(1, platoLiteralSender, "plato-literal", {"plato"});
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ClusterMetric("plato", "LiteralHardReserveCurrentEpochLargeSlots"), 7);
        UNIT_ASSERT_VALUES_EQUAL(ClusterMetric("arnold", "LiteralHardReserveCurrentEpochLargeSlots"), 2);
        UNIT_ASSERT_VALUES_EQUAL(ClusterMetric("plato", "LiteralHardReserveProtectedFreeSlots"), 2);
        UNIT_ASSERT_VALUES_EQUAL(ClusterMetric("arnold", "LiteralHardReserveProtectedFreeSlots"), 5);

        Initialize({
            MakeBackend("plato", 0, 2),
            MakeBackend("arnold", 0, 2),
        });
        RegisterWorker(GwmNodeId_ + 3, 3, "arnold");
        RegisterWorker(GwmNodeId_ + 4, 4, "unconfigured");

        const auto sender = Runtime_->AllocateEdgeActor();
        const auto response = Allocate(
            4,
            sender,
            "mixed-cluster-large",
            {"plato", "plato", "arnold", "unconfigured"});
        const ui64 resourceId = response->Get()->Record.GetNodes().GetResourceId();
        UNIT_ASSERT_VALUES_EQUAL(Metric("LiteralHardReserveCurrentEpochLargeSlots"), 3);
        UNIT_ASSERT_VALUES_EQUAL(ClusterMetric("plato", "LiteralHardReserveCurrentEpochLargeSlots"), 2);
        UNIT_ASSERT_VALUES_EQUAL(ClusterMetric("arnold", "LiteralHardReserveCurrentEpochLargeSlots"), 1);

        Runtime_->Send(new IEventHandle(GwmActorId_, sender, new TEvFreeWorkersNotify(resourceId)));
        GetWaitListSize();
        UNIT_ASSERT_VALUES_EQUAL(ClusterMetric("plato", "LiteralHardReserveCurrentEpochLargeSlots"), 0);
        UNIT_ASSERT_VALUES_EQUAL(ClusterMetric("arnold", "LiteralHardReserveCurrentEpochLargeSlots"), 0);
    }

    void TestGraphLimitUsesConfiguredClusterReserves() {
        // Ten slots per backend. The first reserves ceil(25% * 10) = 3,
        // the second reserves four, and the third contributes all ten.
        TVector<TResourceManagerOptions> backends = {
            MakeBackend("plato", 25),
            MakeBackend("arnold", 0, 4),
            MakeBackend("other", 0),
        };
        const auto targetCapacity = ComputeTargetCapacity(backends);
        Initialize(std::move(backends), {.TargetCapacity = targetCapacity});
        const auto sender = Runtime_->AllocateEdgeActor();
        SendAllocation(24, sender, "over-target-reserve");
        const auto response = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender, TDuration::Seconds(5));
        UNIT_ASSERT(response);
        UNIT_ASSERT(response->Get()->Record.GetError().GetStatusCode() == NYql::NDqProto::StatusIds::LIMIT_EXCEEDED);
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Record.GetError().GetMessage(), "graph task limit of 23");
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Record.GetError().GetMessage(), "source: literal hard reserve");
        UNIT_ASSERT_VALUES_EQUAL(GetWaitListSize(), 0);

        RegisterWorker(GwmNodeId_ + 3, 3, "arnold", 10);
        RegisterWorker(GwmNodeId_ + 4, 4, "other", 10);
        Allocate(23, sender, "at-target-reserve");
    }

private:
    void Initialize(
        TVector<TResourceManagerOptions> backendOptions,
        TGlobalWorkerManagerSchedulingOptions schedulingOptions = {})
    {
        NProto::TDqConfig::TScheduler schedulerConfig;
        schedulerConfig.SetKeepReserveForLiteralRequests(false);
        TGlobalWorkerManagerRuntimeFixture::Initialize(
            schedulerConfig,
            std::move(backendOptions),
            std::move(schedulingOptions));
        WorkerId1_ = RegisterWorker(GwmNodeId_ + 1, 1);
        WorkerId2_ = RegisterWorker(GwmNodeId_ + 2, 2);
    }

    static TResourceManagerOptions MakeBackend(
        const TString& clusterName,
        ui32 percent,
        ui64 minSlots = 0)
    {
        TResourceManagerOptions options;
        options.YtBackend.SetClusterName(clusterName);
        options.YtBackend.SetMaxJobs(2);
        options.YtBackend.SetWorkerCapacity(5);
        options.YtBackend.SetDqLiteralReservePercent(percent);
        options.YtBackend.SetDqLiteralReserveMinSlots(minSlots);
        return options;
    }

    void BecomeFollower() {
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            TActorId(),
            new TEvBecomeFollower(MakeLeaderAttributes(GwmNodeId_ + 100))));
        const auto sender = Runtime_->AllocateEdgeActor();
        Runtime_->Send(new IEventHandle(GwmActorId_, sender, new TEvGetMasterRequest()));
        Runtime_->GrabEdgeEvent<TEvGetMasterResponse>(sender);
    }

    THolder<TEvAllocateWorkersRequest> MakeAllocation(ui32 count, const TString& traceId) const {
        auto request = MakeHolder<TEvAllocateWorkersRequest>(count, "user");
        request->Record.SetTraceId(traceId);
        request->Record.SetCreateComputeActor(false);
        return request;
    }

    void SendAllocation(
        ui32 count,
        const TActorId& sender,
        const TString& traceId,
        std::initializer_list<TString> clusters = {})
    {
        auto request = MakeAllocation(count, traceId);
        for (const auto& cluster : clusters) {
            request->Record.AddWorkerFilterPerTask()->SetClusterName(cluster);
        }
        Runtime_->Send(new IEventHandle(
            GwmActorId_,
            sender,
            request.Release()));
    }

    TEvAllocateWorkersResponse::TPtr Allocate(
        ui32 count,
        const TActorId& sender,
        const TString& traceId,
        std::initializer_list<TString> clusters = {})
    {
        SendAllocation(count, sender, traceId, clusters);
        GetWaitListSize();
        Runtime_->Send(new IEventHandle(GwmActorId_, TActorId(), new TEvTick()));
        auto response = Runtime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(sender, TDuration::Seconds(5));
        UNIT_ASSERT_C(response, "Allocation response timeout for " << traceId);
        UNIT_ASSERT_C(response->Get()->Record.GetNodes().WorkerSize() == count,
            "Unexpected allocation response for " << traceId << ": " << response->Get()->Record.ShortDebugString());
        GetWaitListSize();
        return response;
    }

    ui64 Metric(const TString& name) const {
        return *Sensors_
            ->GetSubgroup("counters", "gwm")
            ->GetSubgroup("component", "scheduler")
            ->GetCounter(name);
    }

    ui64 ClusterMetric(const TString& clusterName, const TString& name) const {
        return *Sensors_
            ->GetSubgroup("counters", "gwm")
            ->GetSubgroup("component", "scheduler")
            ->GetSubgroup("ClusterName", clusterName)
            ->GetCounter(name);
    }

private:
    TString WorkerId1_;
    TString WorkerId2_;
};

class TGlobalWorkerManagerDisconnectTest: public TGlobalWorkerManagerTest {
public:
    UNIT_TEST_SUITE(TGlobalWorkerManagerDisconnectTest);
    UNIT_TEST(TestPerUserLimitAfterNodeDisconnect);
    UNIT_TEST_SUITE_END();

    void SetUp() override {
        InitTestLogger();
        const ui32 nodesNumber = 4;
        ActorRuntime_.Reset(new NActors::TTestActorRuntimeBase(nodesNumber, true));
        const auto nameserverTable = MakeNameserverTable(*ActorRuntime_);
        ActorRuntime_->AddLocalService(GetNameserviceActorId(),
            TActorSetupCmd(NYql::NDqs::CreateDynamicNameserver(nameserverTable), TMailboxType::Simple, 0));
        TVector<TResourceManagerOptions> uploadResourcesOptions;
        const TIntrusivePtr<TTestCoordinationHelper> coordPtr = new TTestCoordinationHelper(NodeId());
        const TIntrusivePtr<TSensorsGroup> sensorsPtr = new TSensorsGroup();
        NProto::TDqConfig::TScheduler schedulerCfg;
        schedulerCfg.SetMaxOperationsPerUser(5);
        schedulerCfg.SetMaxOperations(1000);
        // The worker is pinged once in SetUp, so with the default tick CleanUp would cross the
        // 15s stale threshold mid-test and answer OVERLOADED. Keep it from firing at all.
        const auto gwmActor = CreateGlobalWorkerManager(
            coordPtr, uploadResourcesOptions, CreateMetricsRegistry(sensorsPtr), schedulerCfg,
            TDuration::Seconds(60));
        ActorRuntime_->AddLocalService(MakeWorkerManagerActorID(NodeId()),
            TActorSetupCmd{gwmActor, TMailboxType::Simple, 0});
        FunctionRegistry_ = CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
        auto dqCompFactory = NKikimr::NMiniKQL::GetCompositeWithBuiltinFactory({
            NYql::GetCommonDqFactory(),
            NKikimr::NMiniKQL::GetYqlFactory()
        });
        auto dqTaskTransformFactory = NYql::CreateCompositeTaskTransformFactory({
            NYql::CreateCommonDqTaskTransformFactory()
        });
        auto patternCache = std::make_shared<NKikimr::NMiniKQL::TComputationPatternLRUCache>(
            NKikimr::NMiniKQL::TComputationPatternLRUCache::Config(200_MB, 200_MB));
        auto factory = NTaskRunnerProxy::CreateFactory(
            FunctionRegistry_.Get(), dqCompFactory, dqTaskTransformFactory, patternCache, true);
        for (ui32 i = 1; i < nodesNumber; i++) {
            NYql::NDqs::TLocalWorkerManagerOptions lwmOptions;
            lwmOptions.TaskRunnerInvokerFactory = new NDqs::TTaskRunnerInvokerFactory();
            lwmOptions.TaskRunnerActorFactory = NYql::NDq::NTaskRunnerActor::CreateTaskRunnerActorFactory(
                lwmOptions.Factory, lwmOptions.TaskRunnerInvokerFactory);
            lwmOptions.FunctionRegistry = FunctionRegistry_.Get();
            lwmOptions.Factory = factory;
            auto localWM = CreateLocalWorkerManager(lwmOptions);
            ActorRuntime_->AddLocalService(MakeWorkerManagerActorID(NodeId(i)),
                TActorSetupCmd{localWM, TMailboxType::Simple, 0}, i);
            ActorRuntime_->AddLocalService(GetNameserviceActorId(),
                TActorSetupCmd(NYql::NDqs::CreateDynamicNameserver(nameserverTable), TMailboxType::Simple, 0), i);
        }
        ActorRuntime_->Initialize();
        NActors::TDispatchOptions options;
        options.FinalEvents.emplace_back(NActors::TEvents::TSystem::Bootstrap, nodesNumber);
        ActorRuntime_->DispatchEvents(options);
        auto attributes = NYT::BuildYsonNodeFluently()
            .BeginMap()
            .Item(NCommonAttrs::ACTOR_NODEID_ATTR).Value(NodeId())
            .Item(NCommonAttrs::HOSTNAME_ATTR).Value("localhost")
            .Item(NCommonAttrs::GRPCPORT_ATTR).Value("1")
            .Item(NCommonAttrs::UPLOAD_EXECUTABLE_ATTR).Value("true")
            .EndMap();
        auto leaderEv = MakeHolder<TEvBecomeLeader>(1, "1", NYT::NodeToYsonString(attributes));
        const auto dummyActor = ActorRuntime_->AllocateEdgeActor();
        ActorRuntime_->Send(new IEventHandle(MakeWorkerManagerActorID(NodeId()), dummyActor, leaderEv.Release()));
    }

    void TestPerUserLimitAfterNodeDisconnect() {
        SetupWorkerNodes({{"file0"}});
        const ui32 allocatorNodeIndex = 2;
        const ui32 allocatorNodeId = NodeId(allocatorNodeIndex);
        const auto execActor = ActorRuntime_->AllocateEdgeActor(allocatorNodeIndex);
        const auto allocatorActor = RegisterResourceAllocatorOnNode(5, execActor, allocatorNodeIndex);
        TVector<TVector<TString>> blockedTask(5, {"file0"});
        auto blockedRequest = MakeAllocationRequest(blockedTask, "BlockedTraceId");
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()), allocatorActor, blockedRequest.Release(), 0, allocatorNodeId));
        ActorRuntime_->Send(new IEventHandle(
            MakeWorkerManagerActorID(NodeId()),
            MakeWorkerManagerActorID(NodeId()),
            new TEvInterconnect::TEvNodeDisconnected(allocatorNodeId)));
        // After the disconnect, the per-user operation slot must be freed. Send 5 new allocation
        // requests (MaxOperationsPerUser == 5) with unique TraceIds: they cannot be satisfied (only
        // one worker node, not enough capacity for 5 workers), so they stay suspended in the
        // scheduler. We do not wait for responses here because none arrive until workers become
        // available.
        for (ui32 i = 0; i < 5; ++i) {
            const auto nextExecActor = ActorRuntime_->AllocateEdgeActor(allocatorNodeIndex + 1);
            const auto nextAllocator = RegisterResourceAllocatorOnNode(5, nextExecActor, allocatorNodeIndex + 1);
            TVector<TVector<TString>> task(5, {"file0"});
            auto request = MakeAllocationRequest(task, TStringBuilder() << "TraceId_" << i);
            ActorRuntime_->Send(new IEventHandle(
                MakeWorkerManagerActorID(NodeId()), nextAllocator, request.Release()));
        }

        // Each of the five requests must be queued; a leaked per-user slot would reject one.
        const auto queryActor = ActorRuntime_->AllocateEdgeActor();
        for (ui32 i = 0; i < 5; ++i) {
            Yql::DqsProto::QueryStatusRequest statusReq;
            statusReq.SetSession(TStringBuilder() << "TraceId_" << i);
            ActorRuntime_->Send(new IEventHandle(
                MakeWorkerManagerActorID(NodeId()), queryActor, new TEvQueryStatus(statusReq)));
            auto resp = ActorRuntime_->GrabEdgeEvent<TEvQueryStatusResponse>(queryActor);
            UNIT_ASSERT_C(
                resp->Get()->Record.GetResponse().GetStatus() == "Awaiting",
                TStringBuilder() << "Request " << i << " (TraceId_" << i
                    << ") expected to be queued (Awaiting) but got: "
                    << resp->Get()->Record.GetResponse().GetStatus());
        }

        {
            const auto overflowExecActor = ActorRuntime_->AllocateEdgeActor(allocatorNodeIndex + 1);
            const auto overflowAllocator = RegisterResourceAllocatorOnNode(5, overflowExecActor, allocatorNodeIndex + 1);
            TVector<TVector<TString>> task(5, {"file0"});
            auto request = MakeAllocationRequest(task, "OverflowTraceId");
            ActorRuntime_->Send(new IEventHandle(
                MakeWorkerManagerActorID(NodeId()), overflowAllocator, request.Release()));
            auto resp = ActorRuntime_->GrabEdgeEvent<TEvAllocateWorkersResponse>(overflowExecActor);
            UNIT_ASSERT_EQUAL(
                resp->Get()->Record.GetTResponseCase(),
                NYql::NDqProto::TAllocateWorkersResponse::kError);
            UNIT_ASSERT_EQUAL(
                resp->Get()->Record.GetError().GetStatusCode(),
                NYql::NDqProto::StatusIds::OVERLOADED);
            UNIT_ASSERT_C(
                resp->Get()->Record.GetError().GetMessage().Contains("Too many dq operations"),
                TStringBuilder() << "Unexpected error: " << resp->Get()->Record.GetError().GetMessage());
        }
    }

    TActorId RegisterResourceAllocatorOnNode(
        const ui32 workersCount,
        const TActorId& execActor,
        const ui32 nodeIndex) const
    {
        TIntrusivePtr<NMonitoring::TDynamicCounters> counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto gwmActor = MakeWorkerManagerActorID(NodeId());
        TVector<NYql::NDqProto::TDqTask> tasks(workersCount);
        auto allocator = CreateResourceAllocator(
            gwmActor, execActor, execActor, workersCount, "TraceId", new TDqConfiguration(), counters, tasks);
        return ActorRuntime_->Register(allocator, nodeIndex);
    }
};

Y_UNIT_TEST_SUITE(TGlobalWorkerManagerWarmupUploadTest) {
    Y_UNIT_TEST(AnnouncesTheSameLocationsUsedForUpload) {
        TTempDir tempDir;
        const TString localPath = tempDir.Name() + "/udf";
        const TString content = "warmup resource";
        {
            TFileOutput output(localPath);
            output << content;
        }

        TTestActorRuntimeBase runtime(1, true);
        runtime.AddLocalService(GetNameserviceActorId(),
            TActorSetupCmd(NYql::NDqs::CreateDynamicNameserver(MakeNameserverTable(runtime)), TMailboxType::Simple, 0));
        runtime.Initialize();
        const auto nodeId = runtime.GetNodeId(0);
        THashMap<TString, TActorId> wrappers;
        TVector<TResourceManagerOptions> uploadOptions;
        for (const TString cluster : {"one", "two"}) {
            auto& options = uploadOptions.emplace_back();
            options.YtBackend.SetClusterName(cluster);
            options.YtBackend.SetProxyAddress(cluster + ".yt");
            options.YtBackend.SetUser("test-user");
            options.YtBackend.SetPrefix("//locks/" + cluster);
            options.YtBackend.SetUploadPrefix("//unused-backend-prefix");
            options.UploadPrefix = "//gwm/" + cluster;
            wrappers.emplace(options.YtBackend.GetProxyAddress(), runtime.AllocateEdgeActor());
        }
        auto coordinator = MakeIntrusive<TWarmupUploadCoordinator>(nodeId, wrappers);
        const auto gwm = runtime.Register(CreateGlobalWorkerManager(coordinator, uploadOptions,
            CreateMetricsRegistry(MakeIntrusive<TSensorsGroup>()), NProto::TDqConfig::TScheduler()));
        const auto sender = runtime.AllocateEdgeActor();
        const auto attributes = NYT::BuildYsonNodeFluently()
            .BeginMap()
            .Item(NCommonAttrs::ACTOR_NODEID_ATTR).Value(nodeId)
            .Item(NCommonAttrs::HOSTNAME_ATTR).Value("localhost")
            .Item(NCommonAttrs::GRPCPORT_ATTR).Value("1")
            .EndMap();
        runtime.Send(new IEventHandle(gwm, sender, new TEvBecomeLeader(1, "1", NYT::NodeToYsonString(attributes))));
        runtime.Send(new IEventHandle(gwm, sender, new TEvClusterStatus()));
        runtime.GrabEdgeEvent<TEvClusterStatusResponse>(sender);

        Yql::DqsProto::IsReadyRequest request;
        auto* file = request.AddFiles();
        file->SetObjectId("warmup-id");
        file->SetLocalPath(localPath);
        file->SetObjectType(Yql::DqsProto::TFile::EUDF_FILE);
        file->SetSize(content.size());
        runtime.Send(new IEventHandle(gwm, sender, new TEvIsReady(request)));
        runtime.GrabEdgeEvent<TEvIsReadyResponse>(sender);

        ui32 workerId = 100;
        for (const auto& options : uploadOptions) {
            const auto wrapper = wrappers.at(options.YtBackend.GetProxyAddress());
            const auto write = runtime.GrabEdgeEvent<TEvWriteFile>(wrapper, TDuration::Seconds(10));
            UNIT_ASSERT(write);
            const auto remotePath = std::get<1>(*write->Get()).GetPath();
            UNIT_ASSERT_VALUES_EQUAL(remotePath, options.UploadPrefix + "/udfs/warmup-id");
            auto& uploadedFile = std::get<0>(*write->Get());
            TString uploaded = TString::Uninitialized(content.size());
            UNIT_ASSERT_VALUES_EQUAL(uploadedFile.Pread(uploaded.begin(), uploaded.size(), 0), content.size());
            UNIT_ASSERT_VALUES_EQUAL(uploaded, content);
            runtime.Send(new IEventHandle(write->Sender, wrapper,
                new TEvWriteFileResponse(write->Get()->RequestId, NYT::TErrorOr<void>(), TMaybe<bool>())));

            Yql::DqsProto::RegisterNodeRequest worker;
            worker.SetRole("worker_node");
            worker.SetNodeId(++workerId);
            worker.MutableGuid()->SetDw0(workerId);
            worker.SetClusterName(options.YtBackend.GetClusterName());
            worker.AddKnownNodes(nodeId);
            runtime.Send(new IEventHandle(gwm, sender, new TEvRegisterNode(worker)));
            const auto response = runtime.GrabEdgeEvent<TEvRegisterNodeResponse>(sender);
            const auto& groups = response->Get()->Record.GetResponse().GetDownloadGroups();
            AssertWarmupGroups(groups, TWarmupGroups{
                {{options.YtBackend.GetProxyAddress(), options.UploadPrefix}, {"warmup-id"}}});
            UNIT_ASSERT_VALUES_EQUAL(groups.Get(0).GetUploadPrefix() + "/udfs/" + groups.Get(0).GetFiles(0).GetObjectId(), remotePath);
        }
    }
}

UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerWarmupTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerGraphLimitTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerRunningLimiterTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerRunningLimiterAllocationTimeoutTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerRunningLimiterShrinkTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerControlRemovalTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerAllocationTimeoutTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerStartFollowerTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerForwardedExeFileTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerTimeoutProgressTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerQueueProcessingTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerQueueLimitsTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerAllocationValidationTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerHardReserveTest)
UNIT_TEST_SUITE_REGISTRATION(TGlobalWorkerManagerDisconnectTest)
