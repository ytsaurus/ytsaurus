#include <yt/yql/providers/dq/service/grpc_session.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/executor_pool_basic.h>
#include <contrib/ydb/library/actors/core/hfunc.h>
#include <contrib/ydb/library/actors/core/scheduler_basic.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>

#include <util/system/event.h>

namespace NYql::NDqs {
namespace {

using namespace NActors;

class TPoisonProbe : public TActor<TPoisonProbe>
{
public:
    explicit TPoisonProbe(TManualEvent& poisoned, TManualEvent* barrier = nullptr)
        : TActor(&TPoisonProbe::Handler)
        , Poisoned(poisoned)
        , Barrier(barrier)
    { }

private:
    STRICT_STFUNC(Handler, {
        cFunc(TEvents::TEvPoison::EventType, OnPoison);
        cFunc(TEvents::TEvWakeup::EventType, OnWakeup);
    })

    void OnPoison()
    {
        Poisoned.Signal();
        PassAway();
    }

    void OnWakeup()
    {
        if (Barrier) {
            Barrier->Signal();
        }
    }

    TManualEvent& Poisoned;
    TManualEvent* Barrier;
};

THolder<TActorSystemSetup> MakeSetup()
{
    auto setup = MakeHolder<TActorSystemSetup>();
    setup->NodeId = 1;
    setup->ExecutorsCount = 1;
    setup->Executors.Reset(new TAutoPtr<IExecutorPool>[1]);
    setup->Executors[0] = new TBasicExecutorPool(/*poolId*/ 0, /*threads*/ 1, /*spinThreshold*/ 10, "session-test");
    setup->Scheduler = new TBasicSchedulerThread;
    return setup;
}

} // namespace

Y_UNIT_TEST_SUITE(TSessionTest) {
    Y_UNIT_TEST(CloseWhileReferencedAndRegisterLate) {
        TManualEvent activePoisoned;
        TManualEvent latePoisoned;
        TManualEvent otherPoisoned;
        TManualEvent replacementPoisoned;
        TManualEvent otherBarrier;
        TManualEvent replacementBarrier;
        auto setup = MakeSetup();
        TActorSystem actorSystem(setup);
        actorSystem.Start();
        Y_DEFER { actorSystem.Stop(); };
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TSessionStorage storage(&actorSystem, counters->GetCounter("sessions"));
        UNIT_ASSERT(storage.OpenSession("session", "user"));
        UNIT_ASSERT(storage.OpenSession("other", "user"));
        auto session = storage.GetSession("session");
        auto other = storage.GetSession("other");
        UNIT_ASSERT(session);
        UNIT_ASSERT(other);
        auto activeActor = actorSystem.Register(new TPoisonProbe(activePoisoned), TMailboxType::HTSwap, 0);
        auto lateActor = actorSystem.Register(new TPoisonProbe(latePoisoned), TMailboxType::HTSwap, 0);
        auto otherActor = actorSystem.Register(new TPoisonProbe(otherPoisoned, &otherBarrier), TMailboxType::HTSwap, 0);
        auto replacementActor = actorSystem.Register(new TPoisonProbe(replacementPoisoned, &replacementBarrier), TMailboxType::HTSwap, 0);
        session->AddRequest(activeActor, 1);
        other->AddRequest(otherActor, 1);

        storage.CloseSession("session");
        UNIT_ASSERT(activePoisoned.WaitT(TDuration::Seconds(5)));
        session->AddRequest(lateActor, 2);
        UNIT_ASSERT(latePoisoned.WaitT(TDuration::Seconds(5)));
        UNIT_ASSERT(!storage.GetSession("session"));
        UNIT_ASSERT(storage.OpenSession("session", "user"));
        auto replacement = storage.GetSession("session");
        UNIT_ASSERT(replacement);
        replacement->AddRequest(replacementActor, 1);
        session.reset();

        // A poison sent before the wakeup would terminate the probe before it can acknowledge.
        actorSystem.Send(otherActor, new TEvents::TEvWakeup());
        actorSystem.Send(replacementActor, new TEvents::TEvWakeup());
        UNIT_ASSERT(otherBarrier.WaitT(TDuration::Seconds(5)));
        UNIT_ASSERT(replacementBarrier.WaitT(TDuration::Seconds(5)));
        storage.CloseSession("other");
        storage.CloseSession("session");
        UNIT_ASSERT(otherPoisoned.WaitT(TDuration::Seconds(5)));
        UNIT_ASSERT(replacementPoisoned.WaitT(TDuration::Seconds(5)));
    }

    Y_UNIT_TEST(CleanWhileReferencedAndRegisterLate) {
        TManualEvent activePoisoned;
        TManualEvent latePoisoned;
        auto setup = MakeSetup();
        TActorSystem actorSystem(setup);
        actorSystem.Start();
        Y_DEFER { actorSystem.Stop(); };
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TSessionStorage storage(&actorSystem, counters->GetCounter("sessions"));
        UNIT_ASSERT(storage.OpenSession("session", "user"));
        auto session = storage.GetSession("session");
        UNIT_ASSERT(session);
        auto activeActor = actorSystem.Register(new TPoisonProbe(activePoisoned), TMailboxType::HTSwap, 0);
        auto lateActor = actorSystem.Register(new TPoisonProbe(latePoisoned), TMailboxType::HTSwap, 0);
        session->AddRequest(activeActor, 1);

        storage.Clean(TInstant::Max());
        UNIT_ASSERT(activePoisoned.WaitT(TDuration::Seconds(5)));
        UNIT_ASSERT(!storage.GetSession("session"));
        session->AddRequest(lateActor, 2);
        UNIT_ASSERT(latePoisoned.WaitT(TDuration::Seconds(5)));
    }
}

} // namespace NYql::NDqs
