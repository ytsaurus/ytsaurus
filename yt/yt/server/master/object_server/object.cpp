#include "object.h"

#include "helpers.h"
#include "garbage_collector.h"
#include "object.h"
#include "object_manager.h"
#include "private.h"

#include <yt/yt/server/master/cell_master/serialize.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/multicell_manager.h>

#include <yt/yt/server/master/cypress_server/node.h>

#include <yt/yt/server/master/sequoia_server/revision.h>

#include <yt/yt/server/lib/hive/hive_manager.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

#include <util/generic/algorithm.h>

#include <library/cpp/yt/misc/tls.h>

#ifdef YT_ROPSAN_ENABLE_PTR_TAGGING
#include <yt/yt/core/misc/random.h>
#endif

namespace NYT::NObjectServer {

using namespace NObjectClient;
using namespace NCellMaster;
using namespace NCypressServer;
using namespace NHiveServer;
using namespace NHydra;
using namespace NSequoiaServer;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ObjectServerLogger;

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

TVersionedObjectId GetVersionedObjectReferenceId(const TObject* object)
{
    return object && IsVersionedType(object->GetType())
        ? object->As<TCypressNode>()->GetVersionedId()
        : TVersionedObjectId(GetObjectId(object));
}

std::string FormatObjectId(const TObject* object)
{
    if (!object) {
        return "<null>";
    }
    return IsVersionedType(object->GetType())
        ? ToString(GetVersionedObjectReferenceId(object))
        : ToString(object->GetId());
}

struct TThreadState
{
    NCellMaster::TBootstrap* Bootstrap;
    TEpochContextPtr EpochContext;
    bool IsAutomatonThread;

    bool InTeardownFlag = false;
    int InMutationCounter = 0;

    std::vector<TObject*> ObjectsWithScheduledUnref;
    std::vector<TObject*> ObjectsWithScheduledWeakUnref;

#ifdef YT_ROPSAN_ENABLE_LEAK_DETECTION
    THashSet<TObject*> CreatedObjects;
#endif

    bool IsInMutation() const
    {
        return InMutationCounter > 0;
    }

    bool IsInTeardown() const
    {
        return InTeardownFlag;
    }
};

YT_DEFINE_THREAD_LOCAL(std::optional<TThreadState>, ThreadState);

TThreadState* TryGetThreadState()
{
    auto& threadState = ThreadState();
    return threadState ? &*threadState : nullptr;
}

TThreadState* GetThreadState()
{
    auto& threadState = ThreadState();
    YT_VERIFY(threadState);
    return &*threadState;
}

void FlushObjectUnrefs(TThreadState* threadState)
{
    YT_VERIFY(threadState->IsInMutation());
    YT_VERIFY(!threadState->IsInTeardown());

    const auto& objectManager = threadState->Bootstrap->GetObjectManager();
    while (
        !threadState->ObjectsWithScheduledUnref.empty() ||
        !threadState->ObjectsWithScheduledWeakUnref.empty())
    {
        auto objectsWithScheduledUnref = std::exchange(threadState->ObjectsWithScheduledUnref, {});
        Sort(objectsWithScheduledUnref, TObjectIdComparer());
        for (auto* object : objectsWithScheduledUnref) {
            objectManager->UnrefObject(object);
        }

        auto objectsWithScheduledWeakUnref = std::exchange(threadState->ObjectsWithScheduledWeakUnref, {});
        Sort(objectsWithScheduledWeakUnref, TObjectIdComparer());
        for (auto* object : objectsWithScheduledWeakUnref) {
            objectManager->WeakUnrefObject(object);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

#ifdef YT_ROPSAN_ENABLE_LEAK_DETECTION

void ValidateCreatedObjectsRefs(TThreadState* threadState)
{
    auto createdObjects = std::exchange(threadState->CreatedObjects, {});
    const auto& garbageCollector = threadState->Bootstrap->GetObjectManager()->GetGarbageCollector();
    for (auto* object : createdObjects) {
        if (!object->IsTrunk()) {
            continue;
        }
        if (object->GetObjectRefCounter() == 0 &&
            object->GetObjectWeakRefCounter() == 0 &&
            object->GetObjectEphemeralRefCounter() == 0 &&
            !garbageCollector->IsRegisteredZombie(object) &&
            !garbageCollector->IsEphemeralGhost(object))
        {
            YT_TLOG_ALERT("Object leak detected")
                .With("ObjectId", object->GetId());
        }
    }
}

void OnObjectCreated(TObject* object)
{
    if (auto* threadState = TryGetThreadState(); threadState && threadState->IsInMutation()) {
        EmplaceOrCrash(threadState->CreatedObjects, object);
    }
}

void OnObjectDestroyed(TObject* object)
{
    if (auto* threadState = TryGetThreadState(); threadState && threadState->IsInMutation()) {
        // NB: Could be missing.
        threadState->CreatedObjects.erase(object);
    }
}

#endif

////////////////////////////////////////////////////////////////////////////////

struct TEpochRefCounterShard
{
    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock);
};

constexpr int EpochRefCounterShardCount = 256;
static_assert(IsPowerOf2(EpochRefCounterShardCount), "EpochRefCounterShardCount must be a power of 2");
std::array<TEpochRefCounterShard, EpochRefCounterShardCount> EpochRefCounterShards;

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

bool IsObjectActive(const TObject* object)
{
    if (!IsObjectAlive(object)) {
        return false;
    }

    // This is a highly selective fast-path.
    if (object->GetLifeStage() == EObjectLifeStage::CreationCommitted) {
        return true;
    }

    if (IsHiveMutation()) {
        return true;
    }

    if (object->IsForeign() &&
        object->GetLifeStage() == EObjectLifeStage::CreationPreCommitted)
    {
        return true;
    }

    return false;
}

void ValidateObjectActive(const TObject* object)
{
    YT_TLOG_ALERT_AND_THROW_UNLESS(IsObjectAlive(object), "Object is not alive while validating its life stage")
        .With("ObjectId", GetObjectId(object));

    if (!IsObjectActive(object)) {
        THROW_ERROR_EXCEPTION(
            NObjectClient::EErrorCode::InactiveObjectLifeStage,
            "%v cannot be used since it is in %Qlv life stage",
            object->GetCapitalizedObjectName(),
            object->GetLifeStage());
    }
}

////////////////////////////////////////////////////////////////////////////////

TEpochRefCounter::TEpochRefCounter(TObjectId id)
    : ShardIndex_(GetShardIndex<NDetail::EpochRefCounterShardCount>(id))
{ }

int TEpochRefCounter::GetValue() const
{
    AssertPersistentStateRead();

    auto* shard = &NDetail::EpochRefCounterShards[ShardIndex_];
    auto guard = Guard(shard->Lock);
    auto* threadState = NDetail::GetThreadState();
    return Epoch_ == threadState->EpochContext->CurrentEpoch
        ? Value_
        : 0;
}

int TEpochRefCounter::Increment(int delta)
{
    AssertPersistentStateRead();

    auto* shard = &NDetail::EpochRefCounterShards[ShardIndex_];
    auto guard = Guard(shard->Lock);

    YT_ASSERT(Value_ >= 0);

    auto currentEpoch = GetCurrentEpoch();
    YT_ASSERT(currentEpoch != TEpoch());

    if (currentEpoch != Epoch_) {
        Value_ = 0;
        Epoch_ = currentEpoch;
    }

    auto result = (Value_ += delta);
    YT_ASSERT(result >= 0);
    return result;
}

void TEpochRefCounter::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, ShardIndex_);
    PHOENIX_REGISTER_FIELD(2, Value_);
    PHOENIX_REGISTER_FIELD(3, Epoch_);
}

PHOENIX_DEFINE_TYPE(TEpochRefCounter);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TEpochRefCounter);

////////////////////////////////////////////////////////////////////////////////

#ifdef YT_ROPSAN_ENABLE_PTR_TAGGING

YT_PREVENT_TLS_CACHING TRopSanTag TObject::GenerateRopSanTag()
{
    thread_local TRandomGenerator generator(::time(nullptr));
    return generator.Generate<TRopSanTag>();
}

#endif

TRevision TObject::GetAttributeRevision() const
{
    return AttributeRevision_;
}

TRevision TObject::GetContentRevision() const
{
    return ContentRevision_;
}

void TObject::SetAttributeRevision(TRevision revision)
{
    YT_TLOG_ALERT_IF(AttributeRevision_ > revision, "Trying to set stale attribute revision")
        .With("NodeId", Id_)
        .With("ObjectAttributeRevision", AttributeRevision_)
        .With("NewRevision", revision);
    AttributeRevision_ = revision;
}

void TObject::SetContentRevision(TRevision revision)
{
    YT_TLOG_ALERT_IF(ContentRevision_ > revision, "Trying to set stale content revision")
        .With("NodeId", Id_)
        .With("ObjectContentRevision", ContentRevision_)
        .With("NewRevision", revision);
    ContentRevision_ = revision;
}

TCellTag TObject::GetNativeCellTag() const
{
    return CellTagFromId(Id_);
}

bool TObject::IsBuiltin() const
{
    return IsWellKnownId(Id_);
}

bool TObject::IsSequoia() const
{
    return IsSequoiaId(Id_);
}

int TObject::GetLifeStageVoteCount() const
{
    return LifeStageVoteCount_;
}

void TObject::ResetLifeStageVoteCount()
{
    LifeStageVoteCount_ = 0;
}

int TObject::IncrementLifeStageVoteCount()
{
    return ++LifeStageVoteCount_;
}

int TObject::GetObjectEphemeralRefCounter() const
{
    return EphemeralRefCounter_.GetValue();
}

std::string TObject::GetLowercaseObjectName() const
{
    return Format("object %v", Id_);
}

std::string TObject::GetCapitalizedObjectName() const
{
    return Format("Object %v", Id_);
}

TYPath TObject::GetObjectPath() const
{
    return "";
}

const TAttributeSet* TObject::GetAttributes() const
{
    return Attributes_.get();
}

TAttributeSet* TObject::GetMutableAttributes()
{
    if (!Attributes_) {
        Attributes_ = std::make_unique<TAttributeSet>();
    }
    return Attributes_.get();
}

void TObject::ClearAttributes()
{
    Attributes_.reset();
}

const NYson::TYsonString* TObject::FindAttribute(const std::string& key) const
{
    if (!Attributes_) {
        return nullptr;
    }

    const auto& attributeMap = Attributes_->Attributes();
    auto it = attributeMap.find(key);
    return it != attributeMap.end()
        ? &it->second
        : nullptr;
}

TRevision TObject::GetRevision() const
{
    return Max(AttributeRevision_, ContentRevision_);
}

void TObject::SetModified(EModificationType modificationType)
{
    auto* hydraContext = GetCurrentHydraContext();
    YT_VERIFY(hydraContext);
    auto currentRevision = hydraContext->GetVersion().ToRevision();

    if (IsNativeSequoiaNode(this)) {
        if (auto sequoiaRevision = GetCurrentSequoiaRevision()) {
            bool postponed = false;
            Visit(*sequoiaRevision,
                [&] (const TSequoiaRevisionPrepare& prepareRevision) {
                    prepareRevision.PrepareNodeModification(As<TCypressNode>()->GetVersionedId(), modificationType);
                    postponed = true;
                },
                [&] (const TSequoiaRevisionCommit& commitRevision) {
                    currentRevision = commitRevision.Revision;
                },
                [] (TSequoiaRevisionDisabled /*disabled*/) { });
            if (postponed) {
                return;
            }
        } else {
            YT_TLOG_ALERT("Changing revision of Sequoia node outside of Sequoia revision context")
                .With("NodeId", As<TCypressNode>()->GetVersionedId());
        }
    }

    YT_TLOG_TRACE("Setting revision")
        .With("NodeId", Id_)
        .With("Revision", currentRevision)
        .With("Type", modificationType);

    switch (modificationType) {
        case EModificationType::Attributes:
            SetAttributeRevision(currentRevision);
            break;

        case EModificationType::Content:
            SetContentRevision(currentRevision);
            break;

        default:
            YT_ABORT();
    }
}

int TObject::GetGCWeight() const
{
    return 10;
}

void TObject::CheckInvariants(TBootstrap* bootstrap) const
{
    YT_VERIFY(RefCounter_ >= 0);
    YT_VERIFY(WeakRefCounter_ >= 0);
    YT_VERIFY(ImportRefCounter_ >= 0);
    YT_VERIFY(LifeStageVoteCount_ >= 0);

    {
        const auto& multicellManager = bootstrap->GetMulticellManager();
        if (LifeStageVoteCount_ == multicellManager->GetCellCount()) {
            static const THashSet<EObjectLifeStage> allowedLifeStages = {
                EObjectLifeStage::CreationPreCommitted,
                EObjectLifeStage::CreationCommitted,
                EObjectLifeStage::RemovalAwaitingCellsSync,
                EObjectLifeStage::RemovalPreCommitted,
                EObjectLifeStage::RemovalCommitted,
            };
            YT_VERIFY(allowedLifeStages.contains(LifeStage_));
        } else {
            static const THashSet<EObjectLifeStage> allowedLifeStages = {
                EObjectLifeStage::CreationStarted,
                EObjectLifeStage::CreationPreCommitted,
                EObjectLifeStage::CreationCommitted,
                EObjectLifeStage::RemovalStarted,
                EObjectLifeStage::RemovalPreCommitted,
                EObjectLifeStage::RemovalAwaitingCellsSync,
                EObjectLifeStage::RemovalCommitted,
            };
            YT_VERIFY(allowedLifeStages.contains(LifeStage_));
        }

        const auto& garbageCollector = bootstrap->GetObjectManager()->GetGarbageCollector();
        auto* this_ = const_cast<TObject*>(this);
        YT_VERIFY(
            (LifeStage_ == EObjectLifeStage::RemovalAwaitingCellsSync) ==
            garbageCollector->GetRemovalAwaitingCellsSyncObjects().contains(this_));
    }
}

void TObject::RegisterMetadata(auto&& registrar)
{
    registrar.BeforeSave([] (const TThis* this_, auto& /*context*/) {
        YT_VERIFY(!this_->Flags_.Disposed);
    });

    PHOENIX_REGISTER_FIELD(1, RefCounter_);
    PHOENIX_REGISTER_FIELD(2, WeakRefCounter_);
    PHOENIX_REGISTER_FIELD(3, ImportRefCounter_);
    PHOENIX_REGISTER_FIELD(4, LifeStageVoteCount_);
    PHOENIX_REGISTER_FIELD(5, LifeStage_);
    PHOENIX_REGISTER_FIELD(6, Attributes_,
        .template Serializer<TUniquePtrSerializer<>>());

    registrar.PropertyField(
        /*tag*/ 7,
        "Foreign_",
        &TThis::IsForeign,
        [] (TThis* this_, bool foreign) {
            if (foreign) {
                this_->SetForeign();
            }
        })();

    PHOENIX_REGISTER_FIELD(8, AttributeRevision_);
    PHOENIX_REGISTER_FIELD(9, ContentRevision_);
}

void TObject::SaveEctoplasm(TStreamSaveContext& context) const
{
    YT_VERIFY(RefCounter_ == 0);
    YT_VERIFY(!Flags_.Ghost);

    using NYT::Save;
    Save(context, Flags_.Foreign);
    Save(context, Flags_.Trunk);
    Save(context, WeakRefCounter_);
    Save(context, EphemeralRefCounter_);
#ifdef YT_ROPSAN_ENABLE_PTR_TAGGING
    Save(context, RopSanTag_);
#endif
}

void TObject::LoadEctoplasm(TStreamLoadContext& context)
{
    using NYT::Load;
    Flags_.Foreign = Load<bool>(context);
    Flags_.Trunk = Load<bool>(context);
    Load(context, WeakRefCounter_);
    Load(context, EphemeralRefCounter_);
#ifdef YT_ROPSAN_ENABLE_PTR_TAGGING
    Load(context, RopSanTag_);
#endif
}

PHOENIX_DEFINE_TYPE(TObject);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TObject);

////////////////////////////////////////////////////////////////////////////////

void TObjectIdFormatter::operator()(TStringBuilderBase* builder, const TObject* object) const
{
    FormatValue(builder, object->GetId(), TStringBuf());
}

////////////////////////////////////////////////////////////////////////////////

void TStrongObjectPtrContext::Ref(TObject* object)
{
    auto* threadState = NDetail::GetThreadState();
    YT_VERIFY(threadState->IsInMutation());
    threadState->Bootstrap->GetObjectManager()->RefObject(object);
}

void TStrongObjectPtrContext::Unref(TObject* object)
{
    auto* threadState = NDetail::GetThreadState();
    YT_VERIFY(threadState->IsInMutation() || threadState->IsInTeardown());
    if (threadState->IsInMutation()) {
        threadState->ObjectsWithScheduledUnref.push_back(object);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TWeakObjectPtrContext::Ref(TObject* object)
{
    const auto* threadState = NDetail::GetThreadState();
    YT_VERIFY(threadState->IsInMutation());
    threadState->Bootstrap->GetObjectManager()->WeakRefObject(object);
}

void TWeakObjectPtrContext::Unref(TObject* object)
{
    auto* threadState = NDetail::GetThreadState();
    YT_VERIFY(threadState->IsInMutation() || threadState->IsInTeardown());
    if (threadState->IsInMutation()) {
        threadState->ObjectsWithScheduledWeakUnref.push_back(object);
    }
}

////////////////////////////////////////////////////////////////////////////////

TEphemeralObjectPtrContext TEphemeralObjectPtrContext::Capture()
{
    const auto* threadState = NDetail::GetThreadState();
    const auto& epochContext = threadState->EpochContext;
    YT_VERIFY(epochContext->EphemeralPtrUnrefInvoker);
    return {
        .ObjectManager = threadState->Bootstrap->GetObjectManager(),
        .Epoch = epochContext->CurrentEpoch,
        .EphemeralPtrUnrefInvoker = epochContext->EphemeralPtrUnrefInvoker,
    };
}

bool TEphemeralObjectPtrContext::IsCurrent() const
{
    // For tests only.
    const auto* threadState = NDetail::TryGetThreadState();
    return
        threadState &&
        threadState->IsAutomatonThread &&
        ObjectManager == threadState->Bootstrap->GetObjectManager() &&
        Epoch == threadState->EpochContext->CurrentEpoch;
}

void TEphemeralObjectPtrContext::Ref(TObject* object)
{
    AssertPersistentStateRead();
    ObjectManager->EphemeralRefObject(object);
}

void TEphemeralObjectPtrContext::Unref(TObject* object)
{
    if (const auto* threadState = NDetail::TryGetThreadState()) {
        if (Epoch != threadState->EpochContext->CurrentEpoch) {
            return;
        }
        ObjectManager->EphemeralUnrefObject(object);
    } else {
        ObjectManager->EphemeralUnrefObject(object, Epoch);
    }
}

////////////////////////////////////////////////////////////////////////////////

void InitializeMasterThreadState(
    NCellMaster::TBootstrap* bootstrap,
    TEpochContextPtr epochContext,
    bool isAutomatonThread)
{
    YT_VERIFY(bootstrap);
    YT_VERIFY(epochContext);

    auto& threadState = NDetail::ThreadState();
    YT_VERIFY(!threadState);
    threadState = {
        .Bootstrap = bootstrap,
        .EpochContext = std::move(epochContext),
        .IsAutomatonThread = isAutomatonThread,
    };
}

void FinalizeMasterStateThread()
{
    auto& threadState = NDetail::ThreadState();
    YT_VERIFY(threadState);
    threadState.reset();
}

NCellMaster::TBootstrap* GetBootstrap()
{
    auto& threadState = NDetail::ThreadState();
    YT_VERIFY(threadState);
    return threadState->Bootstrap;
}

void BeginEpoch()
{
    VerifyAutomatonThreadAffinity();

    const auto* threadState = NDetail::GetThreadState();
    const auto& epochContext = threadState->EpochContext;

    YT_VERIFY(epochContext->CurrentEpoch == TEpoch());

    epochContext->EphemeralPtrUnrefInvoker = threadState->Bootstrap
        ->GetHydraFacade()
        ->GetEpochAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::EphemeralPtrUnref);
    epochContext->CurrentEpoch = ++epochContext->CurrentEpochCounter;
}

void EndEpoch()
{
    VerifyAutomatonThreadAffinity();

    const auto* threadState = NDetail::GetThreadState();
    const auto& epochContext = threadState->EpochContext;

    epochContext->EphemeralPtrUnrefInvoker.Reset();
    epochContext->CurrentEpoch = TEpoch();
}

TEpoch GetCurrentEpoch()
{
    AssertPersistentStateRead();

    const auto* threadState = NDetail::GetThreadState();
    return threadState->EpochContext->CurrentEpoch;
}

void BeginMutation()
{
    AssertAutomatonThreadAffinity();

    auto* threadState = NDetail::GetThreadState();
    YT_VERIFY(!threadState->IsInTeardown());
    YT_VERIFY(++threadState->InMutationCounter > 0);

    if (threadState->InMutationCounter == 1) {
        YT_VERIFY(threadState->ObjectsWithScheduledUnref.empty());
        YT_VERIFY(threadState->ObjectsWithScheduledWeakUnref.empty());
#ifdef YT_ROPSAN_ENABLE_LEAK_DETECTION
        YT_VERIFY(threadState->CreatedObjects.empty());
#endif
    }
}

void EndMutation()
{
    AssertAutomatonThreadAffinity();

    auto* threadState = NDetail::GetThreadState();
    NDetail::FlushObjectUnrefs(threadState);

    YT_VERIFY(--threadState->InMutationCounter >= 0);

#ifdef YT_ROPSAN_ENABLE_LEAK_DETECTION
    if (threadState->InMutationCounter == 0) {
        NDetail::ValidateCreatedObjectsRefs(threadState);
    }
#endif
}

bool IsInMutation()
{
    const auto* threadState = NDetail::TryGetThreadState();
    return threadState && threadState->IsInMutation();
}

void BeginTeardown()
{
    VerifyAutomatonThreadAffinity();

    auto* threadState = NDetail::GetThreadState();
    YT_VERIFY(!threadState->IsInMutation());
    YT_VERIFY(!threadState->IsInTeardown());
    threadState->InTeardownFlag = true;
}

void EndTeardown()
{
    VerifyAutomatonThreadAffinity();

    auto* threadState = NDetail::GetThreadState();
    YT_VERIFY(!threadState->IsInMutation());
    YT_VERIFY(threadState->IsInTeardown());
    threadState->InTeardownFlag = false;
}

void FlushObjectUnrefs()
{
    AssertAutomatonThreadAffinity();

    auto* threadState = NDetail::GetThreadState();
    NDetail::FlushObjectUnrefs(threadState);
}

void VerifyAutomatonThreadAffinity()
{
    auto* threadState = NDetail::GetThreadState();
    YT_VERIFY(threadState->IsAutomatonThread);
}

void VerifyPersistentStateRead()
{
    auto* threadState = NDetail::GetThreadState();
    // NB: IsInAutomatonThread is fork-aware while VerifyPersistentStateRead is not.
    if (!threadState->IsAutomatonThread) {
        threadState->Bootstrap->VerifyPersistentStateRead();
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NObjectServer
