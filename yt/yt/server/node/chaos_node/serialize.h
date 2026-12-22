#pragma once

#include "public.h"

#include <yt/yt/server/lib/hydra/serialize.h>

namespace NYT::NChaosNode {

////////////////////////////////////////////////////////////////////////////////

NHydra::TReign GetCurrentReign();
bool ValidateSnapshotReign(NHydra::TReign);
NHydra::EFinalRecoveryAction GetActionToRecoverFromReign(NHydra::TReign reign);

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EChaosReign,
    // 25.4 starts here
    ((Start_25_4)                               (300300)) // h0pless
    ((HydraLogicalRecordId)                     (300301)) // h0pless
    ((IntroduceChaosLeaseManager)               (300302)) // gryzlov-ad
    ((CoordinatorSuspendEnforcment)             (300303)) // gryzlov-ad
    ((ReignInHiveMessages)                      (300304)) // ifsmirnov
    ((AllowChaosLeaseManagerRepeatingDisabling) (300305)) // gryzlov-ad
    ((RevokeChaosLeaseShortcutsOnMigration)     (300306)) // osidorkin
    ((ChaosLeaseEnabledValidationDuringGet)     (300307)) // gryzlov-ad
    ((ChaosLeaseRemoveLeaseOnlyAfterChildren)   (300308)) // gryzlov-ad
    ((FixParentIdDuringChaosLeaseMigration)     (300309)) // gryzlov-ad
    ((FixChaosLeasePersist)                     (300310)) // gryzlov-ad
    ((BlockCardPropagationOnAlter_25_4)         (300311)) // osidorkin
    // 26.1 starts here.
    ((Start_26_1)                               (300400)) // atalmenev
    ((ExpectedPrepareSignature)                 (300401)) // atalmenev
    ((BlockCardPropagationOnAlter_26_1)         (300403)) // osidorkin
    ((GrantChaosLeaseShortcutsToNewCells_26_1)  (300404)) // shamteev
    ((CheckLastTransactionCommitTimestamp_26_1) (300405)) // osidorkin
    ((CheckReplicaPathBeforeApplying_26_1)      (300406)) // osidorkin
    // 26.2 starts here.
    ((Start_26_2)                               (300500)) // sabdenovch
    ((SecondaryIndices)                         (300501)) // sabdenovch
    ((SecondaryIndexTransitionStates)           (300502)) // sabdenovch
    ((BlockCardPropagationOnAlter)              (300503)) // osidorkin
    ((WaitForChaosLeaseRemovalBeforeDisabling)  (300504)) // shamteev
    ((GrantChaosLeaseShortcutsToNewCells)       (300505)) // shamteev
    ((CheckLastTransactionCommitTimestamp)      (300506)) // osidorkin
    ((CheckReplicaPathBeforeApplying)           (300507)) // osidorkin
    ((RemoveOnlyConfirmedMigratedCards)         (300508)) // savrus
    ((RemoveHiveLogicalTime)                    (300509)) // danilalexeev
    ((FixCommitCausalTimeRecovery)              (300510)) // danilalexeev
);

static_assert(TEnumTraits<EChaosReign>::IsMonotonic, "Chaos reign enum is not monotonic");

static_assert(static_cast<int>(TEnumTraits<EChaosReign>::GetMinValue()) >= NHydra::MinChaosReign);
static_assert(static_cast<int>(TEnumTraits<EChaosReign>::GetMaxValue()) <= NHydra::MaxChaosReign);

////////////////////////////////////////////////////////////////////////////////

class TSaveContext
    : public NHydra::TSaveContext
{
public:
    TSaveContext(
        NHydra::ICheckpointableOutputStream* output,
        NLogging::TLogger logger);

    EChaosReign GetVersion() const;
};

////////////////////////////////////////////////////////////////////////////////

class TLoadContext
    : public NHydra::TLoadContext
{
public:
    using NHydra::TLoadContext::TLoadContext;

    EChaosReign GetVersion() const;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChaosNode

#define SERIALIZE_INL_H_
#include "serialize-inl.h"
#undef SERIALIZE_INL_H_
