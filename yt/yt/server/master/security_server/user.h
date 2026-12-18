#pragma once

#include "public.h"
#include "subject.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/server/master/object_server/object.h>

#include <yt/yt/core/yson/consumer.h>

#include <yt/yt/core/ytree/request_complexity_limits.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/phoenix/yson_decl.h>

#include <library/cpp/yt/misc/property.h>

namespace NYT::NSecurityServer {

////////////////////////////////////////////////////////////////////////////////

struct TUserWorkloadStatistics
{
    std::atomic<i64> RequestCount = 0;

    //! Total request time in milliseconds.
    std::atomic<i64> RequestTime = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TUserRequestLimitsOptions
    : public NYTree::TYsonStruct
{
public:
    void SetClusterwide(std::optional<int> value);
    std::optional<int> GetClusterwide() const;

    void SetCellDefault(std::optional<int> value);
    std::optional<int> GetCellDefault() const;

    //! Sets cell-specific limit.
    //! NB: |cellTag| must be valid.
    //! NB: passing null |value| removes cell-specific limit (if any), essentially
    //! enabling fallback to the default (cf. GetForCell).
    void SetForCell(NObjectServer::TCellTag cellTag, std::optional<int> value);

    //! Returns cell-specific limit, if any, or the default.
    std::optional<int> GetForCell(NObjectServer::TCellTag cellTag) const;

    //! Returns cell-specific limits.
    const THashMap<NObjectServer::TCellTag, int>& PerCell() const;

    REGISTER_YSON_STRUCT(TUserRequestLimitsOptions);

    static void Register(TRegistrar registrar);

private:
    std::optional<int> Clusterwide_;
    std::optional<int> Default_;
    THashMap<NObjectServer::TCellTag, int> PerCell_;
};

DEFINE_REFCOUNTED_TYPE(TUserRequestLimitsOptions)

////////////////////////////////////////////////////////////////////////////////

class TUserQueueSizeLimitsOptions
    : public NYTree::TYsonStruct
{
public:
    void SetClusterwide(int value);
    int GetClusterwide() const;

    void SetCellDefault(int value);
    int GetCellDefault() const;

    //! Sets cell-specific limit.
    //! NB: |cellTag| must be valid.
    void SetForCell(NObjectServer::TCellTag cellTag, int value);

    //! Returns cell-specific limit, if any, or the default.
    int GetForCell(NObjectServer::TCellTag cellTag) const;

    //! Returns cell-specific limits.
    const THashMap<NObjectServer::TCellTag, int>& PerCell() const;

    REGISTER_YSON_STRUCT(TUserQueueSizeLimitsOptions);

    static void Register(TRegistrar registrar);

private:
    int Clusterwide_;
    int Default_;
    THashMap<NObjectServer::TCellTag, int> PerCell_;
};

DEFINE_REFCOUNTED_TYPE(TUserQueueSizeLimitsOptions)

////////////////////////////////////////////////////////////////////////////////

struct TUserReadRequestComplexityLimitsOptions
    : public NYTree::TYsonStruct
{
    std::optional<i64> NodeCount;
    std::optional<i64> ResultSize;

    NYTree::TReadRequestComplexityOverrides ToReadRequestComplexityOverrides() const noexcept;

    REGISTER_YSON_STRUCT(TUserReadRequestComplexityLimitsOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TUserReadRequestComplexityLimitsOptions)

////////////////////////////////////////////////////////////////////////////////

struct TUserRequestLimitsConfig
    : public NYTree::TYsonStruct
{
    TUserRequestLimitsOptionsPtr ReadRequestRateLimits;
    TUserRequestLimitsOptionsPtr WriteRequestRateLimits;
    TUserQueueSizeLimitsOptionsPtr RequestQueueSizeLimits;
    TUserReadRequestComplexityLimitsOptionsPtr DefaultReadRequestComplexityLimits;
    TUserReadRequestComplexityLimitsOptionsPtr MaxReadRequestComplexityLimits;

    REGISTER_YSON_STRUCT(TUserRequestLimitsConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TUserRequestLimitsConfig)

////////////////////////////////////////////////////////////////////////////////

class TSerializableUserRequestLimitsOptions
    : public NYTree::TYsonStruct
{
public:
    TUserRequestLimitsOptionsPtr ToLimitsOrThrow(const NCellMaster::IMulticellManagerPtr& multicellManager) const;

    static TSerializableUserRequestLimitsOptionsPtr CreateFrom(
        const TUserRequestLimitsOptionsPtr& options,
        const NCellMaster::IMulticellManagerPtr& multicellManager);

    REGISTER_YSON_STRUCT(TSerializableUserRequestLimitsOptions);

    static void Register(TRegistrar registrar);

private:
    std::optional<int> Clusterwide_;
    std::optional<int> Default_;
    THashMap<std::string, int> PerCell_;
};

DEFINE_REFCOUNTED_TYPE(TSerializableUserRequestLimitsOptions)

////////////////////////////////////////////////////////////////////////////////

class TSerializableUserQueueSizeLimitsOptions
    : public NYTree::TYsonStruct
{
public:
    static TSerializableUserQueueSizeLimitsOptionsPtr CreateFrom(
        const TUserQueueSizeLimitsOptionsPtr& options,
        const NCellMaster::IMulticellManagerPtr& multicellManager);

    TUserQueueSizeLimitsOptionsPtr ToLimitsOrThrow(const NCellMaster::IMulticellManagerPtr& multicellManager) const;

    REGISTER_YSON_STRUCT(TSerializableUserQueueSizeLimitsOptions);

    static void Register(TRegistrar registrar);

private:
    std::optional<int> Clusterwide_;
    int Default_;
    THashMap<std::string, int> PerCell_;
};

DEFINE_REFCOUNTED_TYPE(TSerializableUserQueueSizeLimitsOptions)

////////////////////////////////////////////////////////////////////////////////

class TSerializableUserReadRequestComplexityLimitsOptions
    : public NYTree::TYsonStruct
{
public:
    static TSerializableUserReadRequestComplexityLimitsOptionsPtr CreateFrom(
        const TUserReadRequestComplexityLimitsOptionsPtr& options);

    TUserReadRequestComplexityLimitsOptionsPtr ToLimitsOrThrow() const;

    REGISTER_YSON_STRUCT(TSerializableUserReadRequestComplexityLimitsOptions);

    static void Register(TRegistrar registrar);

private:
    std::optional<i64> NodeCount_;
    std::optional<i64> ResultSize_;
};

DEFINE_REFCOUNTED_TYPE(TSerializableUserReadRequestComplexityLimitsOptions)

////////////////////////////////////////////////////////////////////////////////

struct TSerializableUserRequestLimitsConfig
    : public NYTree::TYsonStruct
{
    static TSerializableUserRequestLimitsConfigPtr CreateFrom(
        const TUserRequestLimitsConfigPtr& config,
        const NCellMaster::IMulticellManagerPtr& multicellManager);

    TUserRequestLimitsConfigPtr ToConfigOrThrow(const NCellMaster::IMulticellManagerPtr& multicellManager) const;

    REGISTER_YSON_STRUCT(TSerializableUserRequestLimitsConfig);

    static void Register(TRegistrar registrar);

private:
    TSerializableUserRequestLimitsOptionsPtr ReadRequestRateLimits_;
    TSerializableUserRequestLimitsOptionsPtr WriteRequestRateLimits_;
    TSerializableUserQueueSizeLimitsOptionsPtr RequestQueueSizeLimits_;
    TSerializableUserReadRequestComplexityLimitsOptionsPtr DefaultReadRequestComplexityLimits_;
    TSerializableUserReadRequestComplexityLimitsOptionsPtr MaxReadRequestComplexityLimits_;
};

DEFINE_REFCOUNTED_TYPE(TSerializableUserRequestLimitsConfig)

////////////////////////////////////////////////////////////////////////////////

class TUser
    : public TSubject
{
public:
    // Limits, bans and removals.
    DEFINE_BYVAL_RW_PROPERTY(bool, Banned);
    DEFINE_BYVAL_RW_PROPERTY(TUserRequestLimitsConfigPtr, ObjectServiceRequestLimits);
    DEFINE_BYVAL_RW_PROPERTY(NConcurrency::TThroughputThrottlerConfigPtr, ChunkServiceUserRequestWeightThrottlerConfig);
    DEFINE_BYVAL_RW_PROPERTY(NConcurrency::TThroughputThrottlerConfigPtr, ChunkServiceUserRequestBytesThrottlerConfig);
    DEFINE_BYVAL_RW_PROPERTY(bool, PendingRemoval);

    struct TActiveTransactionCountLimitsOverride
    {
        int AlertThreshold = 0;
        int Limit = 0;

        using TSaveContext = NCellMaster::TSaveContext;
        using TLoadContext = NCellMaster::TLoadContext;

        PHOENIX_DECLARE_TYPE(TActiveTransactionCountLimitsOverride, 0x531e6e87);
        PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TActiveTransactionCountLimitsOverride);
    };

    DEFINE_BYVAL_RW_PROPERTY(std::optional<TActiveTransactionCountLimitsOverride>, ActiveTransactionCountAlertThresholdAndLimitOverride);

    //! Hashed password used for authentication. If equals to |std::nullopt|,
    //! authentication via password is disabled.
    DEFINE_BYREF_RO_PROPERTY(std::optional<std::string>, HashedPassword);
    //! Salt used for password encryption.
    DEFINE_BYREF_RO_PROPERTY(std::optional<std::string>, PasswordSalt);
    //! Revision of the password that increases every time
    //! password changes.
    DEFINE_BYVAL_RO_PROPERTY(NHydra::TRevision, PasswordRevision);
    //! User tags used for ACE filtration.
    DEFINE_BYREF_RW_PROPERTY(TBooleanFormulaTags, Tags);

    //! User-specific targets selected by user_links attributes on UserLink nodes.
    DEFINE_BYREF_RW_PROPERTY(TUserLinksMap, UserLinks);

    //! Time of the last user's activity.
    DEFINE_BYVAL_RW_PROPERTY(TInstant, LastSeenTime);

    using TStatistics = TEnumIndexedArray<EUserWorkloadType, TUserWorkloadStatistics>;
    DEFINE_BYREF_RW_PROPERTY(TStatistics, Statistics);

public:
    using TSubject::TSubject;
    explicit TUser(TUserId id);

    void SetName(const std::string& name) override;

    std::string GetLowercaseObjectName() const override;
    std::string GetCapitalizedObjectName() const override;
    NYPath::TYPath GetObjectPath() const override;

    //! Uses defaultPath if key is absent or maps to an empty path.
    NYPath::TYPath GetLinkTargetPath(const std::string& key, const NYPath::TYPath& defaultPath) const;

    const NConcurrency::IReconfigurableThroughputThrottlerPtr& GetRequestRateThrottler(EUserWorkloadType workloadType);
    void SetRequestRateThrottler(NConcurrency::IReconfigurableThroughputThrottlerPtr throttler, EUserWorkloadType workloadType);

    std::optional<int> GetRequestRateLimit(EUserWorkloadType workloadType, NObjectServer::TCellTag cellTag = NObjectClient::InvalidCellTag) const;
    void SetRequestRateLimit(std::optional<int> limit, EUserWorkloadType workloadType, NObjectServer::TCellTag cellTag = NObjectClient::InvalidCellTag);

    int GetRequestQueueSizeLimit(NObjectServer::TCellTag cellTag = NObjectClient::InvalidCellTag) const;
    void SetRequestQueueSizeLimit(int limit, NObjectServer::TCellTag cellTag = NObjectClient::InvalidCellTag);

    void Charge(const TUserWorkload& workload);

    bool TryIncrementRequestQueueSize(NObjectClient::TCellTag cellTag);
    void DecrementRequestQueueSize();
    void ResetRequestQueueSize();

    void IncrementFailedExpirationRequestCount();

    //! Sets (encrypted) password for user. Pass null removes password.
    void SetHashedPassword(std::optional<std::string> hashedPassword);
    //! Sets password salt for user. Passing null removes salt.
    void SetPasswordSalt(std::optional<std::string> passwordSalt);

    void SetId(NObjectServer::TObjectId id);

private:
    // Transient
    int RequestQueueSize_ = 0;

    NConcurrency::IReconfigurableThroughputThrottlerPtr ReadRequestRateThrottler_;
    NConcurrency::IReconfigurableThroughputThrottlerPtr WriteRequestRateThrottler_;

    NProfiling::TTimeCounter ReadTimeCounter_;
    NProfiling::TTimeCounter WriteTimeCounter_;

    NProfiling::TCounter RequestCounter_;

    NProfiling::TCounter ReadRequestCounter_;
    NProfiling::TGauge ReadRequestRateLimitGauge_;

    NProfiling::TCounter WriteRequestCounter_;
    NProfiling::TGauge WriteRequestRateLimitGauge_;

    NProfiling::TSummary RequestQueueSizeSummary_;
    NProfiling::TGauge RequestQueueSizeLimitGauge_;

    NProfiling::TCounter FailedExpirationRequestCounter_;

    void InitializeCounters();
    void UpdatePasswordRevision();

    const TUserRequestLimitsOptions& RequestRateLimitsForWorkloadType(EUserWorkloadType type) const;
    TUserRequestLimitsOptions& RequestRateLimitsForWorkloadType(EUserWorkloadType type);

    PHOENIX_DECLARE_TYPE(TUser, 0x933eca39);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TUser);
};

DEFINE_MASTER_OBJECT_TYPE(TUser)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSecurityServer
