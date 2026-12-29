#pragma once

#include "public.h"

#include <yt/yt/server/master/chunk_server/public.h>

#include <yt/yt/server/master/cypress_server/public.h>

#include <yt/yt/server/lib/hydra/serialize.h>
#include <yt/yt/server/lib/hydra/checkpointable_stream.h>

#include <yt/yt/server/master/node_tracker_server/public.h>

#include <yt/yt/server/master/object_server/public.h>

#include <yt/yt/server/master/security_server/public.h>

#include <yt/yt/server/master/table_server/public.h>

#include <yt/yt/server/master/tablet_server/public.h>

#include <yt/yt/server/master/transaction_server/public.h>

#include <yt/yt/core/concurrency/thread_pool.h>

namespace NYT::NCellMaster {

////////////////////////////////////////////////////////////////////////////////

NHydra::TReign GetCurrentReign();
bool ValidateSnapshotReign(NHydra::TReign reign);
NHydra::EFinalRecoveryAction GetActionToRecoverFromReign(NHydra::TReign reign);

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EMasterReign,
    // 25.4 starts here.
    ((Start_25_4)                                                   (3100))  // community bot
    ((HunksInStaticTables)                                          (3101))  // akozhikhov
    ((SealHunkJournalChunkWithMultipleParents)                      (3102))  // akozhikhov
    ((SequoiaTabletCellBundles)                                     (3103))  // danilalexeev
    ((SequoiaMapKeyLengthLimit)                                     (3104))  // babenko
    ((FixSchemaDivergence_25_4)                                     (3105))  // h0pless
    ((SetClipTimestampInAlter)                                      (3106))  // alexelexa
    ((SecondaryIndexAcd)                                            (3107))  // sabdenovch
    ((RestartedNodeState)                                           (3108))  // grphil
    ((SequoiaLinkIsLink)                                            (3109))  // kvk1920
    ((RemoveSchemaRevision)                                         (3110))  // theevilbird
    ((ObjectAccessControlInSequoia)                                 (3111))  // danilalexeev
    ((InplaceReshard)                                               (3112))  // atalmenev
    ((FixRestartedNodesProcessing)                                  (3113))  // grphil
    ((RefactoringAroundChunkStoredReplicas)                         (3114))  // cherepashka
    ((FixSecurityTagsMessingWithChunkListStructure_25_4)            (3115))  // h0pless
    ((FixMaintenanceRequestInconsistencyOnMasterCellAddition)       (3116))  // kvk1920
    ((FixAccountsInSequoiaCopy)                                     (3117))  // babenko
    ((UnresolvedSuffixOnRequestInvolvesSequoia)                     (3118))  // danilalexeev
    ((AddSignatureKeysmithUser)                                     (3119))  // pavook
    ((CreationWithAmpersandInPath)                                  (3120))  // kvk1920
    ((AuthorizedExpiration)                                         (3121))  // koloshmet
    ((RemoveListNodes)                                              (3122))  // h0pless
    ((ChangeSequoiaChunkPurgatory)                                  (3123))  // grphil
    ((ChunkRequisitionActiveEntries)                                (3124))  // shakurov
    ((AddHasRowLevelAceAttribute)                                   (3125))  // coteeq
    ((ColumnConstraintsForTablesOnMaster)                           (3126))  // cherepashka
    ((HydraLogicalRecordId)                                         (3127))  // h0pless
    ((FixStatisticsAccountingUponHunkJournalChunkSeal)              (3128))  // akozhikhov
    ((AddStrongerTxAccessValidationCheck)                           (3129))  // h0pless
    ((StructFieldRenamingAndRemoval)                                (3130))  // s-berdnikov
    ((SequoiaChunkPurgatoryRecordsCount)                            (3131))  // grphil
    ((UnbuiltinSequoiaTabletCellBundles)                            (3132))  // danilalexeev
    ((TransferBundleResources)                                      (3133))  // ifsmirnov
    ((ProvisionalFlush)                                             (3134))  // atalmenev
    ((RerunUpdateModeMigration)                                     (3135))  // h0pless
    ((SetTouchAndAccessTimeInMutationsSynchronously)                (3136))  // koloshmet
    ((ChangedExpirationResetApi)                                    (3137))  // koloshmet
    ((ExplicitAccountSetOnSequoiaNodeCreation)                      (3138))  // danilalexeev
    ((PersistAccountStatisticsGossip)                               (3139))  // theevilbird
    ((RemoveRecalculationMaxReplicasPerFailureDomainFlag)           (3140))  // theevilbird
    ((IncreaseTabletToCellRatioDefaultToEffectiveInfinity)          (3141))  // alexelexa
    ((AddConstraintsIntoMasterSnapshot)                             (3142))  // cherepashka
    ((SaveOriginatorTabletsAfterReshard)                            (3143))  // atalmenev
    ((RemoveChunkReplicaReasonFix)                                  (3144))  // grphil
    ((SmoothMovementOrdered)                                        (3145))  // ifsmirnov
    ((FixSequoiaNodeAclParsing)                                     (3146))  // danilalexeev
    ((AddPerTabletConflictHorizonTimestamp)                         (3147))  // ponasenko-rs
    ((UserClusterwideRequestRateLimits)                             (3148))  // shakurov
    ((SortUniqueTxReplicatedToCellTags)                             (3149))  // shakurov
    ((FixMirroredTransactionCreationFailure)                        (3150))  // kvk1920
    ((SafeRemovalJobScheduling)                                     (3151))  // grphil
    ((ReturnSecondaryMastersCellConfigAsResponseForNodeHeartbeat)   (3152))  // cherepashka
    ((FixDynamicallyPropagatedMastersCellTags)                      (3153))  // aleksandra-zh
    ((DataNodeValidationFullHeartbeats)                             (3154))  // danilalexeev
    ((FillAttributesOnNativeCellDuringMaterialization)              (3155))  // h0pless
    ((LocationIndiciesInChunkConfirmation)                          (3156))  // cherepashka
    ((KulenovClock)                                                 (3157))  // aleksandra-zh
    ((ReignInHiveMessages_25_4)                                     (3158))  // ifsmirnov
    ((TransferableInheritedAttributes_25_4)                         (3159))  // kvk1920
    ((TweakChunkMergerTraversalInfoAfterRebalance_25_4)             (3160))  // aleksandra-zh, shakurov
    ((PersistLastCellAggregatedStateReliability_25_4)               (3161))  // aleksandra-zh
    ((FixEffectiveAclForScion_25_4)                                 (3162))  // danilalexeev
    ((FixPerCellLimitsReplicationOnSecondary_25_4)                  (3163))  // cherepashka
    ((InferrumUdfs_25_4)                                            (3164))  // babenko

    // 26.1 starts here.
    ((Start_26_1)                                                   (3200))  // community bot
    ((SecondaryIndexUnfoldedNames)                                  (3201))  // sabdenovch
    ((LocationIndiciesInChunkConfirmation_26_1)                     (3202))  // cherepashka
    ((KulenovClock_26_1)                                            (3203))  // aleksandra-zh
    ((ReignInHiveMessages)                                          (3204))  // ifsmirnov
    ((TransferableInheritedAttributes)                              (3205))  // kvk1920
    ((ReshardRedirectionHint)                                       (3206))  // atalmenev
    ((TweakChunkMergerTraversalInfoAfterRebalance)                  (3207))  // aleksandra-zh, shakurov
    ((AddBundleControllerUser)                                      (3208))  // atalmenev
    ((HunkTabletActions)                                            (3209))  // akozhikhov
    ((PersistLastCellAggregatedStateReliability)                    (3210))  // aleksandra-zh
    ((ReduceSchemaModeAndOptimizeFor)                               (3211))  // cherepashka
    ((AccountStatisticsUpdatesInGossip)                             (3212))  // theevilbird
    ((FixResolveForSourcePathInCopy)                                (3213))  // cherepashka
    ((ForbidIndexedChunkFormatWithErasure)                          (3214))  // akozhikhov
    ((ForbidRemovingTableLinkedToHunkStorage)                       (3215))  // akozhikhov
    ((BoomerangMutationForMirroredTransaction)                      (3216))  // kvk1920
    ((FixTamedCellReplicationToSecondaryMasters)                    (3217))  // ifsmirnov
    ((RemoveCompatsAroundStartTransaction)                          (3218))  // h0pless
    ((FixDescendingSortOrderValidationInBeginUpload)                (3219))  // h0pless
    ((SomeTablesIgnoreCommitOrderingInheritance)                    (3220))  // sabdenovch
    ((FixEffectiveAclForScion)                                      (3221))  // danilalexeev
    ((FixPerCellLimitsReplicationOnSecondary)                       (3222))  // cherepashka
    ((RevertFixDescendingSortOrderValidationInBeginUpload)          (3223))  // h0pless
    ((RemoveNativeTxExternalizationEnabledFlag)                     (3224))  // h0pless
    ((RemoveAllowCrossShardDynamicTableCopying)                     (3225))  // ponasenko-rs
    ((FixSignalingToRttAboutTableCreation)                          (3226))  // akozhikhov
    ((IntroduceHunkJournalChunkFormat)                              (3227))  // akozhikhov
    ((IntroduceDistributedJournalChunkFormat)                       (3228))  // apollo1321
    ((InternCypressProxyConfig)                                     (3229))  // h0pless
    ((RemoveEnableSequoiaReplicasInMedium)                          (3230))  // grphil
    ((ValidateReshardComplexity)                                    (3231))  // sabdenovch
    ((FixTabletCellBundleInheritance)                               (3232))  // kvk120
    ((IncreaseVitalReplicationFactor)                               (3233))  // aleksandra-zh
    ((RemoveStagedNodesInTransactions)                              (3234))  // theevilbird
    ((AbortStuckTransactions)                                       (3235))  // h0pless
    ((DontValidateTransactionPermissionsOnPartitipants_26_1)        (3236))  // kvk1920
    ((DoNotCreateSplitActionsIfTooManyTablets)                      (3237))  // alexelexa
    ((IntroduceLogicalMountRevision)                                (3238))  // alexelexa
    ((SendTableTabletBalancerConfigToTablet)                        (3239))  // navasardianna
    ((ChunkMergerUsageAttributeInAccount)                           (3240))  // cherepashka
    ((DefaultUserClusterwideLimitToCellLimit_26_1)                  (3241))  // shakurov
    ((DropMulticellIndex)                                           (3242))  // cherepashka
    ((HandleOptimizeForInBeginUpload)                               (3243))  // h0pless
    ((MakeVectorizedSubbatchSizeDynamiclyConfigurable)              (3244))  // danilalexeev
    ((KulenovClockPart2)                                            (3245))  // aleksandra-zh
    ((StrongOrderingTags)                                           (3246))  // h0pless
    ((NativeClientUnfoldedIndexPartialBackCompat)                   (3247))  // sabdenovch
    ((ExpectedPrepareSignature_26_1)                                (3248))  // atalmenev
    ((HunkChunkTreeStatisticsOverhaul)                              (3249))  // akozhikhov
    ((TableBackupAttributes)                                        (3250))  // grphil
    ((FixStuckTransactionAbortForBannedUsers_26_1)                  (3251))  // kvk1920
    ((DeadSequoiaReplicasRemovalHydraReignCheck)                    (3252))  // grphil
    ((AbortNodeCreationInSequoiaTransaction)                        (3253))  // theevilbird
    ((SendTabletOriginatorsWhenMountTable_26_1)                     (3254))  // dave11ar
    ((InferrumUdfs_26_1)                                            (3255))  // babenko
    ((PrerequisiteTransactionsHeldFor2PCViaLeases_26_1)             (3256))  // shakurov
    ((DropOngoingStatisticsUpdateRequestMapping)                    (3257))  // danilalexeev
    ((FixReferencedHunkErasureDiskSpace_26_1)                       (3258))  // akozhikhov
    ((RecomputeHunkRelatedChunkStatisticsAgain)                     (3259))  // akozhikhov
    ((FixHunkStorageRemovalError_26_1)                              (3260))  // akozhikhov
    ((DeadSequoiaReplicasRemovalHydraTermCheck)                     (3261))  // grphil
    ((FixHunkChunkWeightStatisticsHistogram)                        (3262))  // akozhikhov
    ((NewWayToStoreHunkChunkListStatistics_26_1)                    (3263))  // akozhikhov
    ((SequoiaRevision_26_1)                                         (3264))  // kvk1920
    ((PrelockTracker_26_1)                                          (3265))  // kvk1920
    ((FixValidationHeartbeatSchedulingAndClearing)                  (3266))  // grphil
    ((ExpirationArmingTime_26_1)                                    (3267))  // theevilbird

    // 26.2 doesn't exist.
    // 26.3 starts here.
    ((Start_26_2)                                                   (3300))  // ermolovd
    ((RemoveStagedNodesInTransactions_26_2)                         (3301))  // theevilbird
    ((AbortStuckTransactions_26_2)                                  (3302))  // h0pless
    ((DisableModificationTimeUpdateInChunkMerger)                   (3303))  // h0pless
    ((DontValidateTransactionPermissionsOnPartitipants)             (3304))  // kvk1920
    ((IntroduceLogicalMountRevision_26_2)                           (3305))  // alexelexa
    ((SendTableTabletBalancerConfigToTablet_26_2)                   (3306))  // navasardianna
    ((ChunkMergerUsageAttributeInAccount_26_2)                      (3307))  // cherepashka
    ((DefaultUserClusterwideLimitToCellLimit)                       (3308))  // shakurov
    ((DropMulticellIndex_26_2)                                      (3309))  // cherepashka
    ((HandleOptimizeForInBeginUpload_26_2)                          (3310))  // h0pless
    ((KulenovClockPart2_26_2)                                       (3311))  // aleksandra-zh
    ((StrongOrderingTags_26_2)                                      (3312))  // h0pless
    ((NativeClientUnfoldedIndexPartialBackCompat_26_2)              (3313))  // sabdenovch
    ((ExpectedPrepareSignature)                                     (3314))  // atalmenev
    ((TableBackupAttributes_26_2)                                   (3315))  // grphil
    ((FixStuckTransactionAbortForBannedUsers_26_2)                  (3316))  // kvk1920
    ((HunkChunkTreeStatisticsOverhaul_26_2)                         (3317))  // akozhikhov
    ((InferrumUdfs)                                                 (3318))  // babenko
    ((AbortNodeCreationInSequoiaTransaction_26_2)                   (3319))  // theevilbird
    ((SendTabletOriginatorsWhenMountTable_26_2)                     (3320))  // dave11ar
    ((PrerequisiteTransactionsHeldFor2PCViaLeases_26_2)             (3321))  // shakurov
    ((DropOngoingStatisticsUpdateRequestMapping_26_2)               (3322))  // danilalexeev
    ((FixReferencedHunkErasureDiskSpace)                            (3323))  // akozhikhov
    ((RecomputeHunkRelatedChunkStatisticsAgain_26_2)                (3324))  // akozhikhov
    ((FixHunkStorageRemovalError)                                   (3325))  // akozhikhov
    ((DeadSequoiaReplicasRemovalHydraTermCheck_26_2)                (3326))  // grphil
    ((ValidateChaosReplicationProgressOnTableMount)                 (3327))  // osidorkin
    ((FixHunkChunkWeightStatisticsHistogram_26_2)                   (3328))  // akozhikhov
    ((NewWayToStoreHunkChunkListStatistics)                         (3329))  // akozhikhov
    ((SequoiaRevision_26_2)                                         (3330))  // kvk1920
    ((SecondaryIndexUnfoldedColumnsSerializationFix)                (3331))  // sabdenovch
    ((PrelockTracker_26_2)                                          (3332))  // kvk1920
    ((ScratchChunkListKind)                                         (3333))  // babenko
    ((FixValidationHeartbeatSchedulingAndClearing_26_2)             (3334))  // grphil
    ((ExpirationArmingTime_26_2)                                    (3335))  // theevilbird
    ((VerboseChunkLogging)                                          (3336))  // evanevannnn
    ((FixBoomerangWaveEviction)                                     (3337))  // babenko
    ((DropHasHunkChunkListUserAttribute)                            (3338))  // babenko
    ((FixWaitableLocksAccumulation)                                 (3339))  // ivpiskarev
    ((DetachChunkTrees)                                             (3340))  // babenko
    ((ChunkMergerInfo)                                              (3341))  // aleksandra-zh
    ((CustomCumulativeDataWeightForNewQueues)                       (3342))  // akozhikhov
    ((SkipScratchChunkListParent)                                   (3343))  // babenko
    ((AggregateStateType)                                           (3344))  // buyval01
    ((LogicalHunkDataWeight)                                        (3345))  // akozhikhov
    ((DeprecateArbitraryDataVersionSettings)                        (3346))  // sabdenovch
    ((NoSuchYPathMethod)                                            (3347))  // kvk1920
    ((PersistNodeLeaseTimeoutBeforeExtension)                       (3348))  // danilalexeev
    ((MiscHunkStorageFixes)                                         (3349))  // akozhikhov
    ((IntroduceStoresUpdateThrottler)                               (3350))  // alexelexa
    ((MasterCellGroups)                                             (3351))  // evanevannnn
    ((LegacyBaseIOConfigs)                                          (3352))  // ifsmirnov
    ((NodeRegistrationRevision)                                     (3353))  // evanevannnn
    ((AddPerUserActiveTransactionCountLimit)                        (3354))  // ivpiskarev
    ((ChunkListRefactoring)                                         (3355))  // grphil
    ((SecondaryIndexMoveWithinCell)                                 (3356))  // sabdenovch
    ((TwoPhaseAlterTable)                                           (3357))  // ifsmirnov
    ((SetEmptyRequisitionIndexOnImportByDefault)                    (3358))  // theevilbird
    ((AccumulatePreloadPendingStoreCountCorrectly)                  (3359))  // sabdenovch
    ((RecomputeAllTabletCellStatistics)                             (3360))  // sabdenovch
    ((ClearSequoiaLastSeenReplicasOnMaster)                         (3361))  // aleksandra-zh
    ((IgnoreMissingLeaseCellsOnForcedTransactionAbort)              (3362))  // shakurov
    ((FixCrossMediumHistoricallyNonVital)                           (3363))  // kvk1920
    ((PersistLastSequoiaReplicasCommitTimestamp)                    (3364))  // grphil
    ((DynamicTableChunkProlongation)                                (3365))  // sabdenovch
    ((ReedSolomon46And55)                                           (3366))  // savrus
    ((ForbidMergingTabletsWithCumulativeDataWeight)                 (3367))  // akozhikhov
    ((FixHunkTabletValidateReshard)                                 (3368))  // akozhikhov
    ((BatchUnstageChunkTrees)                                       (3369))  // aleksandra-zh
    ((HydraCausalTime_26_2)                                         (3370))  // danilalexeev
    ((FixPreserveAclUnderTransaction)                               (3371))  // achains
    ((CheckPendingLocksAfterPrelockRelease_26_2)                    (3372))  // ivpiskarev
    ((AccountMasterCellGroupLimits)                                 (3373))  // evanevannnn
    ((LocationSpecificMaintenance)                                  (3374))  // evanevannnn
    ((ValidateHunkChunksRemovalDuringPrepare)                       (3375))  // akozhikhov
    ((TransactionSupervisorCausalTimestamps_26_2)                   (3376))  // danilalexeev
    ((CleanupCrossCellCopyCompats)                                  (3377))  // h0pless
    ((RemoveChunkWiseAccountingMigrationAccount)                    (3378))  // theevilbird
    ((ForbidNonExternalSequoiaChunkOwners)                          (3379))  // babenko
    ((ValidateDesiredTabletCountBeforeSet)                          (3380))  // alexelexa
    ((XorAndEvenOddErasureCodecs_26_3)                              (3381))  // babenko
    ((DistributeOriginatorChunkSizes_26_3)                          (3382))  // dave11ar

    // 27.1 starts here.
    ((Start_27_1)                                                   (3400))  // ermolovd
    ((SequoiaSecondaryIndices)                                      (3401))  // sabdenovch
    ((HydraCausalTime)                                              (3402))  // danilalexeev
    ((CheckPendingLocksAfterPrelockRelease)                         (3403))  // ivpiskarev
    ((TransactionSupervisorCausalTimestamps)                        (3404))  // danilalexeev
    ((CleanupCrossCellCopyCompats_27_1)                             (3405))  // h0pless
    ((FilteredDataNodeMediumDirectory)                              (3406))  // aleksandra-zh
    ((ForbidNonExternalSequoiaChunkOwners_27_1)                     (3407))  // babenko
    ((FixSecondaryIndexMovementFlag)                                (3408))  // sabdenovch
    ((RemoveChunkWiseAccountingMigrationAccount_27_1)               (3409))  // theevilbird
    ((ConfigureSolomonExporterViaDynConfig_27_1)                    (3410))  // ivanzhukov
    ((ReplaceAlertsWithThrowsInTxManager)                           (3411))  // h0pless
    ((ValidateDesiredTabletCountBeforeSet_27_1)                     (3412))  // alexelexa
    ((XorAndEvenOddErasureCodecs)                                   (3413))  // babenko
    ((DistributeOriginatorChunkSizes)                               (3414))  // dave11ar
    ((IncreaseMaxMediumCount)                                       (3415))  // aleksandra-zh
    ((ProjectionSecondaryIndices)                                   (3416))  // sabdenovch
    ((CloneSequoiaMapNodesWithoutChildren)                          (3417))  // evanevannnn
    ((RemoveEnableRecursiveNodeRemovalLocking)                      (3418))  // aleksandra-zh
    ((IgnoreRepeatedNodeReachabilityUpdates)                        (3419))  // evanevannnn
    ((PluginNodes)                                                  (3420))  // aleksandra-zh
    ((ReplicateChunksToS3)                                          (3421))  // ponasenko-rs
    ((UpdateRetryReadOnOrderedStoreRotationFlag)                    (3422))  // akozhikhov
);

static_assert(TEnumTraits<EMasterReign>::IsMonotonic, "Master reign enum is not monotonic");

static_assert(static_cast<int>(TEnumTraits<EMasterReign>::GetMinValue()) >= NHydra::MinMasterReign);
static_assert(static_cast<int>(TEnumTraits<EMasterReign>::GetMaxValue()) <= NHydra::MaxMasterReign);

////////////////////////////////////////////////////////////////////////////////

class TSaveContext
    : public NHydra::TSaveContext
{
public:
    TSaveContext(
        NHydra::ICheckpointableOutputStream* output,
        NLogging::TLogger logger,
        NConcurrency::IThreadPoolPtr backgroundThreadPool);
    TSaveContext(
        IZeroCopyOutput* output,
        const TSaveContext* parentContext);

    TEntitySerializationKey RegisterInternedYsonString(NYson::TYsonString str);

    EMasterReign GetVersion();

private:
    const TSaveContext* const ParentContext_ = nullptr;

    using TYsonStringMap = THashMap<NYson::TYsonString, TEntitySerializationKey>;
    TYsonStringMap InternedYsonStrings_;
};

////////////////////////////////////////////////////////////////////////////////

class TLoadContext
    : public NHydra::TLoadContext
{
public:
    DEFINE_BYVAL_RO_PROPERTY(TBootstrap*, Bootstrap);

public:
    TLoadContext(
        TBootstrap* bootstrap,
        NHydra::ICheckpointableInputStream* input,
        NConcurrency::IThreadPoolPtr backgroundThreadPool);
    TLoadContext(
        IZeroCopyInput* input,
        const TLoadContext* parentContext);

    NObjectServer::TObject* GetWeakGhostObject(NObjectServer::TObjectId id) const;

    template <class T>
    const TInternRegistryPtr<T>& GetInternRegistry() const;

    NYson::TYsonString GetInternedYsonString(TEntitySerializationKey key);
    TEntitySerializationKey RegisterInternedYsonString(NYson::TYsonString str);

    EMasterReign GetVersion();

private:
    std::vector<NYson::TYsonString> InternedYsonStrings_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellMaster

#define SERIALIZE_INL_H_
#include "serialize-inl.h"
#undef SERIALIZE_INL_H_
