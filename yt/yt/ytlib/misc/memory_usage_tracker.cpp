#include "memory_usage_tracker.h"

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/misc/error.h>
#include <yt/yt/core/misc/ref_counted_tracker.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/library/profiling/solomon/helpers.h>

#include <library/cpp/yt/containers/enum_indexed_array.h>

#include <library/cpp/yt/logging/private.h>

#include <tcmalloc/malloc_extension.h>

#include <algorithm>

namespace NYT {

using namespace NLogging;
using namespace NProfiling;
using namespace NThreading;

////////////////////////////////////////////////////////////////////////////////

using ECategory = INodeMemoryTracker::ECategory;
using TPoolTag = INodeMemoryTracker::TPoolTag;
using TCategoryPoolPair = std::pair<EMemoryCategory, std::optional<TPoolTag>>;

////////////////////////////////////////////////////////////////////////////////

constexpr int ReferenceAddressMapShardCountLog = 13;
constexpr int ReferenceAddressMapShardCount = 1 << ReferenceAddressMapShardCountLog;
constexpr int ReferenceAddressExpectedAlignmentLog = 4;

////////////////////////////////////////////////////////////////////////////////

void TNodeMemoryTrackerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("check_per_category_limit_overcommit", &TThis::CheckPerCategoryLimitOvercommit)
        .Default(false);
    registrar.Parameter("system_categories_update_period", &TThis::SystemCategoriesUpdatePeriod)
        .Default(TDuration::Seconds(1));
}

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TNodeMemoryTracker)

class TNodeMemoryTracker
    : public INodeMemoryTracker
{
public:
    TNodeMemoryTracker(
        i64 totalLimit,
        const TNodeMemoryTrackerConfigPtr& config,
        const std::vector<std::pair<ECategory, i64>>& limits,
        const TLogger& logger,
        const TProfiler& profiler,
        const IInvokerPtr& invoker);

    i64 GetTotalLimit() const override;
    i64 GetTotalUsed() const override;
    i64 GetTotalFree() const override;
    bool IsTotalExceeded() const override;

    i64 GetExplicitLimit(ECategory category) const override;
    i64 GetLimit(ECategory category, const std::optional<TPoolTag>& poolTag = {}) const override;
    i64 GetUsed(ECategory category, const std::optional<TPoolTag>& poolTag = {}) const override;
    i64 GetFree(ECategory category, const std::optional<TPoolTag>& poolTag = {}) const override;
    bool IsExceeded(ECategory category, const std::optional<TPoolTag>& poolTag = {}) const override;

    void SetTotalLimit(i64 newLimit) override;
    void SetCategoryLimit(ECategory category, i64 newLimit) override;
    void AdjustCategoryLimit(ECategory category, i64 adjustedLimit) override;
    void SetPoolWeight(const TPoolTag& poolTag, std::optional<i64> newWeight) override;
    void SetPoolRatio(const TPoolTag& poolTag, std::optional<double> newRatio) override;
    i64 GetPoolUsed(const TPoolTag& poolTag) const override;
    i64 GetPoolLimit(const TPoolTag& poolTag) const override;
    bool IsPoolExceeded(const TPoolTag& poolTag) const override;

    // Always succeeds, may lead to an overcommit.
    bool Acquire(ECategory category, i64 size, const std::optional<TPoolTag>& poolTag = {}) override;
    TError TryAcquire(ECategory category, i64 size, const std::optional<TPoolTag>& poolTag = {}) override;
    TError TryChange(ECategory category, i64 size, const std::optional<TPoolTag>& poolTag = {}) override;
    void Release(ECategory category, i64 size, const std::optional<TPoolTag>& poolTag = {}) override;
    i64 UpdateUsage(ECategory category, i64 newUsage) override;

    IMemoryUsageTrackerPtr WithCategory(
        ECategory category,
        std::optional<TPoolTag> poolTag = {}) override;

    void ClearTrackers() override;

    TSharedRef Track(TSharedRef reference, EMemoryCategory category, std::optional<TPoolTag> poolTag, bool keepExistingTracking) override;
    TErrorOr<TSharedRef> TryTrack(
        TSharedRef reference,
        EMemoryCategory category,
        std::optional<TPoolTag> poolTag,
        bool keepExistingTracking) override;

    void Reconfigure(const TNodeMemoryTrackerConfigPtr& config) override;

    void Start() override;

private:
    class TTrackedReferenceHolder
        : public TSharedRangeHolder
    {
    public:
        TTrackedReferenceHolder(
            TNodeMemoryTrackerPtr tracker,
            TSharedRef underlying,
            EMemoryCategory category,
            std::optional<TPoolTag> poolTag)
            : Tracker_(std::move(tracker))
            , Underlying_(std::move(underlying))
            , Category_(category)
            , PoolTag_(std::move(poolTag))
        { }

        ~TTrackedReferenceHolder() override
        {
            Tracker_->RemoveStateOrDecreaseUsageCounter(Underlying_, Category_, std::move(PoolTag_));
        }

        // TSharedRangeHolder overrides.
        TSharedRangeHolderPtr Clone(const TSharedRangeHolderCloneOptions& options) override
        {
            if (options.KeepMemoryReferenceTracking) {
                return this;
            }
            return Underlying_.GetHolder()->Clone(options);
        }

        std::optional<size_t> GetTotalByteSize() const override
        {
            return Underlying_.GetHolder()->GetTotalByteSize();
        }

    private:
        const TNodeMemoryTrackerPtr Tracker_;
        const TSharedRef Underlying_;
        const EMemoryCategory Category_;
        const std::optional<TPoolTag> PoolTag_;
    };

    const TLogger Logger;
    const TProfiler Profiler_;

    YT_DECLARE_SPIN_LOCK(TPaddedSpinLock, SpinLock_);

    bool CheckPerCategoryLimitOvercommit_ = false;

    NConcurrency::TPeriodicExecutorPtr UpdateExecutor_;

    std::atomic<i64> TotalLimit_;

    std::atomic<i64> TotalUsed_ = 0;
    std::atomic<i64> TotalFree_ = 0;

    struct TCategory
    {
        std::atomic<i64> Limit = std::numeric_limits<i64>::max();
        std::atomic<i64> Used = 0;
        std::atomic<i64> AdjustedLimit = std::numeric_limits<i64>::max();
    };

    TEnumIndexedArray<ECategory, TCategory> Categories_;

    struct TPool
        : public TRefCounted
        , public TNonCopyable
    {
        TPoolTag Tag;
        std::atomic<i64> TotalUsed = 0;
        std::atomic<std::optional<i64>> Weight;
        std::atomic<std::optional<double>> Ratio;
        TEnumIndexedArray<ECategory, std::atomic<i64>> Used;

        TPool() = default;
    };

    THashMap<TPoolTag, TIntrusivePtr<TPool>> Pools_;
    std::atomic<i64> TotalPoolWeight_ = 0;

    struct TState
    {
        TRef Reference;
        THashMap<TCategoryPoolPair, i64> CategoryPoolPairToUsage;
        TMemoryUsageTrackerGuard MemoryGuard;
    };

    using TReferenceKey = std::pair<uintptr_t, size_t>;

    // Aligned to a cache line to avoid false sharing between adjacent shards.
    struct alignas(CacheLineSize) TReferenceAddressMapShard
    {
        THashMap<TReferenceKey, TState> Map;
        YT_DECLARE_SPIN_LOCK(TSpinLock, SpinLock);
    };

    std::vector<TReferenceAddressMapShard> ReferenceAddressToState_;

    TEnumIndexedArray<EMemoryCategory, IMemoryUsageTrackerPtr> CategoryTrackers_;
    THashMap<TPoolTag, TEnumIndexedArray<EMemoryCategory, IMemoryUsageTrackerPtr>> PoolTrackers_;

    void InitCategoryTrackers();
    void UpdateSystemCategories();

    i64 DoGetLimit(ECategory category) const;
    i64 DoGetLimit(ECategory category, const TPool* pool) const;
    i64 DoGetLimit(const TPool* pool) const;
    i64 DoGetUsed(ECategory category) const;
    i64 DoGetUsed(ECategory category, const TPool* pool) const;
    i64 DoGetUsed(const TPool* pool) const;
    i64 DoGetFree(ECategory category) const;
    i64 DoGetFree(ECategory category, const TPool* pool) const;

    TError DoTryAcquire(ECategory category, i64 size, TPool* pool);
    void DoAcquire(ECategory category, i64 size, TPool* pool);
    void DoRelease(ECategory category, i64 size, TPool* pool);

    TPool* FindPool(const TPoolTag& poolTag);
    const TPool* FindPool(const TPoolTag& poolTag) const;
    TPool* GetOrRegisterPool(const TPoolTag& poolTag);
    TPool* GetOrRegisterPool(const std::optional<TPoolTag>& poolTag);
    i64 CalculatePoolLimit(i64 limit, const TPool* pool) const;
    void SetupPoolProfilers(ECategory category, const TPoolTag& poolTag);

    TReferenceKey GetReferenceKey(TRef ref);
    TReferenceAddressMapShard& GetReferenceAddressMapShard(TReferenceKey key);
    TError TryCreateStateOrIncrementUsageCounter(TRef rawReference, EMemoryCategory category, std::optional<TPoolTag> poolTag, bool allowOvercommit);
    void RemoveStateOrDecreaseUsageCounter(TRef rawReference, EMemoryCategory category, std::optional<TPoolTag> poolTag);
    TError TryChangeCategoryPoolUsage(TState* state, EMemoryCategory category, std::optional<TPoolTag> poolTag, i64 delta, bool allowOvercommit);
    std::optional<TCategoryPoolPair> GetCategoryPoolByUsage(const THashMap<TCategoryPoolPair, i64>& usage);
    ECategory GetCategoryByUsage(const THashMap<TCategoryPoolPair, i64>& usage);
    std::optional<TPoolTag> GetPoolTagByUsage(const THashMap<TCategoryPoolPair, i64>& usage);
    TErrorOr<TSharedRef> DoTryTrackMemory(
        TSharedRef reference,
        EMemoryCategory category,
        std::optional<TPoolTag> poolTag,
        bool keepExistingTracking,
        bool allowOvercommit);
};

DEFINE_REFCOUNTED_TYPE(TNodeMemoryTracker)

////////////////////////////////////////////////////////////////////////////////

class TMemoryUsageTracker
    : public IMemoryUsageTracker
{
public:
    TMemoryUsageTracker(
        INodeMemoryTrackerPtr memoryTracker,
        ECategory category,
        std::optional<TPoolTag> poolTag)
        : MemoryTracker_(std::move(memoryTracker))
        , Category_(category)
        , PoolTag_(std::move(poolTag))
    { }

    TError TryAcquire(i64 size) override
    {
        return MemoryTracker_->TryAcquire(Category_, size, PoolTag_);
    }

    TError TryChange(i64 size) override
    {
        return MemoryTracker_->TryChange(Category_, size, PoolTag_);
    }

    bool Acquire(i64 size) override
    {
        return MemoryTracker_->Acquire(Category_, size, PoolTag_);
    }

    void Release(i64 size) override
    {
        MemoryTracker_->Release(Category_, size, PoolTag_);
    }

    void SetLimit(i64 size) override
    {
        MemoryTracker_->SetCategoryLimit(Category_, size);
    }

    void AdjustLimit(i64 adjustedLimit) override
    {
        MemoryTracker_->AdjustCategoryLimit(Category_, adjustedLimit);
    }

    i64 GetLimit() const override
    {
        return MemoryTracker_->GetLimit(Category_, PoolTag_);
    }

    i64 GetUsed() const override
    {
        return MemoryTracker_->GetUsed(Category_, PoolTag_);
    }

    i64 GetFree() const override
    {
        return MemoryTracker_->GetFree(Category_, PoolTag_);
    }

    bool IsExceeded() const override
    {
        return MemoryTracker_->IsExceeded(Category_, PoolTag_);
    }

    TSharedRef Track(
        TSharedRef reference,
        bool keepHolder) override
    {
        return MemoryTracker_->Track(std::move(reference), Category_, PoolTag_, keepHolder);
    }

    virtual TErrorOr<TSharedRef> TryTrack(
        TSharedRef reference,
        bool keepHolder) override
    {
        return MemoryTracker_->TryTrack(std::move(reference), Category_, PoolTag_, keepHolder);
    }

private:
    const INodeMemoryTrackerPtr MemoryTracker_;
    const ECategory Category_;
    const std::optional<TPoolTag> PoolTag_;
};

////////////////////////////////////////////////////////////////////////////////

TNodeMemoryTracker::TNodeMemoryTracker(
    i64 totalLimit,
    const TNodeMemoryTrackerConfigPtr& config,
    const std::vector<std::pair<ECategory, i64>>& limits,
    const TLogger& logger,
    const TProfiler& profiler,
    const IInvokerPtr& invoker)
    : Logger(logger)
    , Profiler_(profiler.WithSparse())
    , CheckPerCategoryLimitOvercommit_(config->CheckPerCategoryLimitOvercommit)
    , UpdateExecutor_(invoker
        ? New<NConcurrency::TPeriodicExecutor>(
            invoker,
            BIND(&TNodeMemoryTracker::UpdateSystemCategories, MakeWeak(this)),
            config->SystemCategoriesUpdatePeriod)
        : nullptr)
    , TotalLimit_(totalLimit)
    , TotalFree_(totalLimit)
    , ReferenceAddressToState_(ReferenceAddressMapShardCount)
{
    profiler.AddFuncGauge("/total_limit", MakeStrong(this), [this] {
        return GetTotalLimit();
    });
    profiler.AddFuncGauge("/total_used", MakeStrong(this), [this] {
        return GetTotalUsed();
    });
    profiler.AddFuncGauge("/total_free", MakeStrong(this), [this] {
        return GetTotalFree();
    });

    for (auto category : TEnumTraits<ECategory>::GetDomainValues()) {
        auto categoryProfiler = profiler.WithTag("category", FormatEnum(category));

        categoryProfiler.AddFuncGauge("/used", MakeStrong(this), [this, category] {
            return DoGetUsed(category);
        });
        categoryProfiler.AddFuncGauge("/limit", MakeStrong(this), [this, category] {
            return DoGetLimit(category);
        });
    }

    for (auto [category, limit] : limits) {
        YT_VERIFY(limit >= 0);
        Categories_[category].Limit.store(limit);
    }

    InitCategoryTrackers();
}

void TNodeMemoryTracker::InitCategoryTrackers()
{
    for (auto category : TEnumTraits<EMemoryCategory>::GetDomainValues()) {
        CategoryTrackers_[category] = New<TMemoryUsageTracker>(this, category, std::nullopt);
    }
}

void TNodeMemoryTracker::ClearTrackers()
{
    for (auto category : TEnumTraits<EMemoryCategory>::GetDomainValues()) {
        CategoryTrackers_[category] = nullptr;
    }

    for (auto& it : PoolTrackers_) {
        for (auto category : TEnumTraits<EMemoryCategory>::GetDomainValues()) {
            it.second[category] = nullptr;
        }
    }
}

i64 TNodeMemoryTracker::GetTotalLimit() const
{
    return TotalLimit_.load();
}

i64 TNodeMemoryTracker::GetTotalUsed() const
{
    return TotalUsed_.load() - Categories_[EMemoryCategory::AllocFragmentation].Used.load();
}

i64 TNodeMemoryTracker::GetTotalFree() const
{
    return std::max(
        GetTotalLimit() - GetTotalUsed(),
        static_cast<i64>(0));
}

bool TNodeMemoryTracker::IsTotalExceeded() const
{
    return GetTotalUsed() >= GetTotalLimit();
}

i64 TNodeMemoryTracker::GetExplicitLimit(ECategory category) const
{
    return Categories_[category].Limit.load();
}

i64 TNodeMemoryTracker::GetLimit(
    ECategory category,
    const std::optional<TPoolTag>& poolTag) const
{
    if (!poolTag) {
        return DoGetLimit(category);
    }

    auto guard = Guard(SpinLock_);

    auto* pool = FindPool(*poolTag);

    return DoGetLimit(category, pool);
}

i64 TNodeMemoryTracker::GetPoolLimit(const TPoolTag& poolTag) const
{
    auto guard = Guard(SpinLock_);

    auto* pool = FindPool(poolTag);

    return DoGetLimit(pool);
}

i64 TNodeMemoryTracker::CalculatePoolLimit(i64 limit, const TPool* pool) const
{
    if (!pool) {
        return limit;
    }

    YT_ASSERT_SPINLOCK_AFFINITY(SpinLock_);

    auto saturatingCastToInteger = [] (double value) {
        return value >= std::numeric_limits<i64>::max() ? std::numeric_limits<i64>::max() : static_cast<i64>(value);
    };

    auto result = limit;

    auto totalPoolWeight = TotalPoolWeight_.load();
    auto poolWeight = pool->Weight.load();
    auto poolRatio = pool->Ratio.load();

    if (poolWeight) {
        YT_VERIFY(totalPoolWeight >= *poolWeight);
        if (totalPoolWeight == 0) {
            return 0;
        }

        auto fpResult = 1.0 * limit / totalPoolWeight * (*poolWeight);
        result = std::min(saturatingCastToInteger(fpResult), result);
    }

    if (poolRatio) {
        result = std::min(saturatingCastToInteger(limit * (*poolRatio)), result);
    }

    return result;
}

i64 TNodeMemoryTracker::DoGetLimit(ECategory category) const
{
    return std::min(std::min(Categories_[category].AdjustedLimit.load(), Categories_[category].Limit.load()), GetTotalLimit());
}

i64 TNodeMemoryTracker::DoGetLimit(ECategory category, const TPool* pool) const
{
    auto limit = DoGetLimit(category);
    return CalculatePoolLimit(limit, pool);
}

i64 TNodeMemoryTracker::DoGetLimit(const TPool* pool) const
{
    auto limit = GetTotalLimit();
    return CalculatePoolLimit(limit, pool);
}

i64 TNodeMemoryTracker::GetUsed(ECategory category, const std::optional<TPoolTag>& poolTag) const
{
    if (!poolTag) {
        return DoGetUsed(category);
    }

    auto guard = Guard(SpinLock_);

    auto* pool = FindPool(*poolTag);

    if (!pool) {
        return 0;
    }

    return DoGetUsed(category, pool);
}

i64 TNodeMemoryTracker::GetPoolUsed(const TPoolTag& poolTag) const
{
    auto guard = Guard(SpinLock_);

    auto* pool = FindPool(poolTag);

    if (!pool) {
        return 0;
    }

    return DoGetUsed(pool);
}

i64 TNodeMemoryTracker::DoGetUsed(ECategory category) const
{
    return Categories_[category].Used.load();
}

i64 TNodeMemoryTracker::DoGetUsed(ECategory category, const TPool* pool) const
{
    return pool->Used[category].load();
}

i64 TNodeMemoryTracker::DoGetUsed(const TPool* pool) const
{
    return pool->TotalUsed.load();
}

i64 TNodeMemoryTracker::GetFree(ECategory category, const std::optional<TPoolTag>& poolTag) const
{
    auto freeMemory = std::max(static_cast<i64>(0), DoGetFree(category));

    if (!poolTag) {
        return freeMemory;
    }

    auto guard = Guard(SpinLock_);

    auto* pool = FindPool(*poolTag);

    if (!pool) {
        return 0;
    }

    auto poolFreeMemory = std::max(static_cast<i64>(0), DoGetFree(category, pool));
    return std::min(freeMemory, poolFreeMemory);
}

i64 TNodeMemoryTracker::DoGetFree(ECategory category) const
{
    auto limit = DoGetLimit(category);
    auto used = DoGetUsed(category);
    return std::min(limit - used, GetTotalFree());
}

i64 TNodeMemoryTracker::DoGetFree(ECategory category, const TPool* pool) const
{
    auto limit = DoGetLimit(category, pool);
    auto used = DoGetUsed(category, pool);
    return std::min(limit - used, GetTotalFree());
}

bool TNodeMemoryTracker::IsExceeded(ECategory category, const std::optional<TPoolTag>& poolTag) const
{
    if (IsTotalExceeded()) {
        return true;
    }

    if (DoGetUsed(category) >= DoGetLimit(category)) {
        return true;
    }

    if (!poolTag) {
        return false;
    }

    auto guard = Guard(SpinLock_);

    auto* pool = FindPool(*poolTag);

    if (!pool) {
        return false;
    }

    return DoGetUsed(category, pool) >= DoGetLimit(category, pool);
}

void TNodeMemoryTracker::SetTotalLimit(i64 newLimit)
{
    YT_VERIFY(newLimit >= 0);

    auto guard = Guard(SpinLock_);

    auto delta = newLimit - TotalLimit_.load();

    TotalLimit_.store(newLimit);
    TotalFree_ += delta;
}

void TNodeMemoryTracker::SetCategoryLimit(ECategory category, i64 newLimit)
{
    YT_VERIFY(newLimit >= 0);

    auto guard = Guard(SpinLock_);

    Categories_[category].Limit.store(newLimit);
}

void TNodeMemoryTracker::AdjustCategoryLimit(ECategory category, i64 adjustedLimit)
{
    YT_VERIFY(adjustedLimit >= 0);

    auto guard = Guard(SpinLock_);

    Categories_[category].AdjustedLimit.store(adjustedLimit);
}

void TNodeMemoryTracker::SetPoolWeight(const TPoolTag& poolTag, std::optional<i64> newWeight)
{
    auto weight = newWeight.value_or(0);

    YT_VERIFY(weight >= 0);

    auto guard = Guard(SpinLock_);

    auto* pool = GetOrRegisterPool(poolTag);
    auto oldWeight = pool->Weight.load().value_or(0);

    TotalPoolWeight_ += weight - oldWeight;
    pool->Weight = newWeight;
}

void TNodeMemoryTracker::SetPoolRatio(const TPoolTag& poolTag, std::optional<double> newRatio)
{
    auto guard = Guard(SpinLock_);

    auto* pool = GetOrRegisterPool(poolTag);

    pool->Ratio = newRatio;
}

bool TNodeMemoryTracker::IsPoolExceeded(const TPoolTag& poolTag) const
{
    if (IsTotalExceeded()) {
        return true;
    }

    auto guard = Guard(SpinLock_);

    auto* pool = FindPool(poolTag);

    if (!pool) {
        return false;
    }

    return DoGetUsed(pool) >= DoGetLimit(pool);
}

bool TNodeMemoryTracker::Acquire(ECategory category, i64 size, const std::optional<TPoolTag>& poolTag)
{
    auto guard = Guard(SpinLock_);

    auto* pool = GetOrRegisterPool(poolTag);

    DoAcquire(category, size, pool);

    bool overcommitted = false;

    auto currentFree = TotalFree_.load();
    if (currentFree < 0) {
        overcommitted = true;

        YT_TLOG_WARNING("Total memory overcommit detected")
            .With("Debt", -currentFree)
            .With("RequestCategory", category)
            .With("RequestSize", size);
    }

    if (pool) {
        auto poolUsed = DoGetUsed(category, pool);
        auto poolLimit = DoGetLimit(category, pool);
        if (poolUsed > poolLimit) {
            overcommitted = true;

            YT_TLOG_WARNING("Per-pool memory overcommit detected")
                .With("Debt", poolUsed - poolLimit)
                .With("RequestCategory", category)
                .With("PoolTag", *poolTag)
                .With("RequestSize", size);
        }
    }

    if (CheckPerCategoryLimitOvercommit_) {
        auto categoryUsed = DoGetUsed(category);
        auto categoryLimit = DoGetLimit(category);
        if (categoryUsed > categoryLimit) {
            overcommitted = true;

            YT_TLOG_WARNING("Per-category memory overcommit detected")
                .With("Debt", categoryUsed - categoryLimit)
                .With("RequestCategory", category)
                .With("RequestSize", size);
        }
    }

    return !overcommitted;
}

TError TNodeMemoryTracker::TryAcquire(ECategory category, i64 size, const std::optional<TPoolTag>& poolTag)
{
    auto guard = Guard(SpinLock_);

    auto* pool = GetOrRegisterPool(poolTag);

    return DoTryAcquire(category, size, pool);
}

TError TNodeMemoryTracker::TryChange(ECategory category, i64 size, const std::optional<TPoolTag>& poolTag)
{
    YT_VERIFY(size >= 0);

    auto guard = Guard(SpinLock_);

    auto* pool = GetOrRegisterPool(poolTag);

    auto currentSize = DoGetUsed(category, pool);
    if (size > currentSize) {
        return DoTryAcquire(category, size - currentSize, pool);
    } else if (size < currentSize) {
        DoRelease(category, currentSize - size, pool);
    }
    return {};
}

TError TNodeMemoryTracker::DoTryAcquire(ECategory category, i64 size, TPool* pool)
{
    YT_VERIFY(size >= 0);
    YT_ASSERT_SPINLOCK_AFFINITY(SpinLock_);

    auto freeMemory = DoGetFree(category);
    if (size > freeMemory) {
        return TError(
            "Not enough memory to serve %Qlv acquisition request",
            category)
            .With("bytes_free", freeMemory)
            .With("bytes_requested", size);
    }

    if (pool) {
        auto poolFreeMemory = DoGetFree(category, pool);
        if (size > poolFreeMemory) {
            return TError(
                "Not enough memory to serve %Qlv request in pool %Qv",
                category,
                pool->Tag)
                .With("bytes_free", poolFreeMemory)
                .With("bytes_requested", size);
        }
    }

    DoAcquire(category, size, pool);

    return {};
}

void TNodeMemoryTracker::DoAcquire(ECategory category, i64 size, TPool* pool)
{
    YT_VERIFY(size >= 0);
    YT_ASSERT_SPINLOCK_AFFINITY(SpinLock_);

    TotalUsed_ += size;
    TotalFree_ -= size;
    Categories_[category].Used += size;

    if (pool) {
        pool->Used[category] += size;
        pool->TotalUsed += size;
    }
}

void TNodeMemoryTracker::DoRelease(ECategory category, i64 size, TPool* pool)
{
    YT_VERIFY(size >= 0);
    YT_ASSERT_SPINLOCK_AFFINITY(SpinLock_);

    TotalUsed_ -= size;
    YT_VERIFY(TotalUsed_ >= 0);

    TotalFree_ += size;

    Categories_[category].Used -= size;
    YT_VERIFY(Categories_[category].Used >= 0);

    if (pool) {
        pool->Used[category] -= size;
        YT_VERIFY(pool->Used[category] >= 0);

        pool->TotalUsed -= size;
        YT_VERIFY(pool->TotalUsed >= 0);
    }
}

void TNodeMemoryTracker::Release(ECategory category, i64 size, const std::optional<TPoolTag>& poolTag)
{
    auto guard = Guard(SpinLock_);

    auto* pool = GetOrRegisterPool(poolTag);

    DoRelease(category, size, pool);
}

i64 TNodeMemoryTracker::UpdateUsage(ECategory category, i64 newUsage)
{
    auto oldUsage = GetUsed(category);
    if (oldUsage < newUsage) {
        Acquire(category, newUsage - oldUsage);
    } else {
        Release(category, oldUsage - newUsage);
    }
    return oldUsage;
}

void TNodeMemoryTracker::SetupPoolProfilers(ECategory category, const TPoolTag& poolTag)
{
    auto* pool = GetOrRegisterPool(poolTag);

    auto categoryProfiler = Profiler_
        .WithTag("category", FormatEnum(category))
        .WithTag("pool", ToString(poolTag));

    categoryProfiler.AddFuncGauge("/pool_used", pool, [pool, category] {
        return pool->Used[category].load();
    });

    categoryProfiler.AddFuncGauge("/pool_limit", pool, [this, pool, this_ = MakeStrong(this), category] {
        auto guard = Guard(SpinLock_);
        return DoGetLimit(category, pool);
    });
}

IMemoryUsageTrackerPtr TNodeMemoryTracker::WithCategory(
    ECategory category,
    std::optional<TPoolTag> poolTag)
{
    if (poolTag) {
        auto guard = Guard(SpinLock_);

        auto it = PoolTrackers_.find(poolTag.value());

        if (it.IsEnd()) {
            TEnumIndexedArray<EMemoryCategory, IMemoryUsageTrackerPtr> trackers;
            SetupPoolProfilers(category, *poolTag);
            auto tracker = New<TMemoryUsageTracker>(
                this,
                category,
                poolTag);
            trackers[category] = tracker;
            PoolTrackers_.insert_or_assign(std::move(poolTag.value()), std::move(trackers));
            return tracker;
        } else {
            auto& trackers = it->second;

            if (auto tracker = trackers[category]) {
                return tracker;
            } else {
                SetupPoolProfilers(category, *poolTag);
                tracker = New<TMemoryUsageTracker>(
                    this,
                    category,
                    std::move(poolTag));
                trackers[category] = tracker;
                return tracker;
            }
        }
    } else {
        auto tracker = CategoryTrackers_[category];

        YT_VERIFY(tracker != nullptr);

        return tracker;
    }
}

TNodeMemoryTracker::TReferenceKey TNodeMemoryTracker::GetReferenceKey(TRef ref)
{
    YT_VERIFY(ref);
    return TReferenceKey(reinterpret_cast<uintptr_t>(ref.Begin()), ref.Size());
}

TNodeMemoryTracker::TReferenceAddressMapShard& TNodeMemoryTracker::GetReferenceAddressMapShard(TReferenceKey key)
{
    // Fibonacci hashing. Sharding by raw address bits is prone to severe skew,
    // since heap allocations are aligned to 16/32/64/...-byte boundaries.
    auto hashedKey = (key.first >> ReferenceAddressExpectedAlignmentLog) * 0x9E3779B97F4A7C15ULL;
    return ReferenceAddressToState_[hashedKey >> (64 - ReferenceAddressMapShardCountLog)];
}

TSharedRef TNodeMemoryTracker::Track(
    TSharedRef reference,
    EMemoryCategory category,
    std::optional<TPoolTag> poolTag,
    bool keepExistingTracking)
{
    auto refOrError = DoTryTrackMemory(
        std::move(reference),
        category,
        std::move(poolTag),
        keepExistingTracking,
        /*allowOvercommit*/ true);

    YT_VERIFY(refOrError.IsOK());
    return refOrError.Value();
}

TErrorOr<TSharedRef> TNodeMemoryTracker::TryTrack(
    TSharedRef reference,
    EMemoryCategory category,
    std::optional<TPoolTag> poolTag,
    bool keepExistingTracking)
{
    return DoTryTrackMemory(
        std::move(reference),
        category,
        std::move(poolTag),
        keepExistingTracking,
        /*allowOvercommit*/ false);
}

void TNodeMemoryTracker::Reconfigure(const TNodeMemoryTrackerConfigPtr& config)
{
    auto guard = Guard(SpinLock_);

    CheckPerCategoryLimitOvercommit_ = config->CheckPerCategoryLimitOvercommit;

    if (UpdateExecutor_) {
        UpdateExecutor_->SetPeriod(config->SystemCategoriesUpdatePeriod);
    }
}

void TNodeMemoryTracker::Start()
{
    if (UpdateExecutor_) {
        UpdateExecutor_->Start();
    }
}

void TNodeMemoryTracker::UpdateSystemCategories()
{
    YT_TLOG_DEBUG("Updating system categories memory usage");

    i64 bytesUsed = tcmalloc::MallocExtension::GetNumericProperty("generic.current_allocated_bytes").value_or(0);
    i64 bytesCommitted = tcmalloc::MallocExtension::GetNumericProperty("generic.heap_size").value_or(0);
    auto newFragmentation = std::max<i64>(0, bytesCommitted - bytesUsed);

    auto newFootprint = bytesUsed;
    for (auto memoryCategory : TEnumTraits<EMemoryCategory>::GetDomainValues()) {
        if (memoryCategory == EMemoryCategory::UserJobs ||
            memoryCategory == EMemoryCategory::Footprint ||
            memoryCategory == EMemoryCategory::AllocFragmentation ||
            memoryCategory == EMemoryCategory::TmpfsLayers)
        {
            continue;
        }

        newFootprint -= DoGetUsed(memoryCategory);
    }
    newFootprint = std::max<i64>(newFootprint, 0);

    auto oldFootprint = UpdateUsage(EMemoryCategory::Footprint, newFootprint);
    auto oldFragmentation = UpdateUsage(EMemoryCategory::AllocFragmentation, newFragmentation);

    i64 profiling = GetCountersBytesAlive();
    i64 oldProfiling = UpdateUsage(EMemoryCategory::Profiling, profiling);
    i64 logging = TRefCountedTracker::Get()->GetBytesAlive(GetRefCountedTypeKey<NLogging::NDetail::TMessageBufferTag>());
    i64 oldLogging = UpdateUsage(EMemoryCategory::Logging, logging);

    YT_TLOG_INFO("System categories memory usage updated")
        .With("BytesCommitted", bytesCommitted)
        .With("BytesUsed", bytesUsed)
        .WithFormat("Footprint", "%v -> %v", oldFootprint, newFootprint)
        .WithFormat("Fragmentation", "%v -> %v", oldFragmentation, newFragmentation)
        .WithFormat("Profiling", "%v -> %v", oldProfiling, profiling)
        .WithFormat("Logging", "%v -> %v", oldLogging, logging);
}

TErrorOr<TSharedRef> TNodeMemoryTracker::DoTryTrackMemory(
    TSharedRef reference,
    EMemoryCategory category,
    std::optional<TPoolTag> poolTag,
    bool keepExistingTracking,
    bool allowOvercommit)
{
    if (!reference) {
        return reference;
    }

    auto rawReference = TRef(reference);
    const auto& holder = reference.GetHolder();

    // Reference could be without a holder, e.g. empty reference.
    if (!holder) {
        YT_VERIFY(reference.Begin() == TRef::MakeEmpty().Begin());
        return reference;
    }

    auto error = TryCreateStateOrIncrementUsageCounter(rawReference, category, poolTag, allowOvercommit);
    if (!error.IsOK()) {
        return error;
    }

    auto underlyingHolder = holder->Clone({.KeepMemoryReferenceTracking = keepExistingTracking});
    auto underlyingReference = TSharedRef(rawReference, std::move(underlyingHolder));
    return TSharedRef(
        rawReference,
        New<TTrackedReferenceHolder>(this, std::move(underlyingReference), category, std::move(poolTag)));
}

TError TNodeMemoryTracker::TryCreateStateOrIncrementUsageCounter(
    TRef rawReference,
    EMemoryCategory category,
    std::optional<TPoolTag> poolTag,
    bool allowOvercommit)
{
    auto key = GetReferenceKey(rawReference);
    auto& shard = GetReferenceAddressMapShard(key);

    auto guard = Guard(shard.SpinLock);

    if (auto it = shard.Map.find(key); it != shard.Map.end()) {
        return TryChangeCategoryPoolUsage(&it->second, category, std::move(poolTag), /*delta*/ 1, allowOvercommit);
    }

    auto it = EmplaceOrCrash(shard.Map, key, TState{.Reference = rawReference});
    return TryChangeCategoryPoolUsage(&it->second, category, std::move(poolTag), /*delta*/ 1, allowOvercommit);
}

void TNodeMemoryTracker::RemoveStateOrDecreaseUsageCounter(TRef rawReference, EMemoryCategory category, std::optional<TPoolTag> poolTag)
{
    auto key = GetReferenceKey(rawReference);
    auto& shard = GetReferenceAddressMapShard(key);
    auto guard = Guard(shard.SpinLock);

    auto it = GetIteratorOrCrash(shard.Map, key);
    auto& state = it->second;

    // Overcommit is not expected when while state is removing, because the counter is not incremented.
    YT_VERIFY(TryChangeCategoryPoolUsage(&state, category, std::move(poolTag), /*delta*/ -1, /*allowOvercommit*/ true)
        .IsOK());

    if (state.CategoryPoolPairToUsage.empty()) {
        shard.Map.erase(it);
    }
}

TError TNodeMemoryTracker::TryChangeCategoryPoolUsage(
    TState* state,
    EMemoryCategory category,
    std::optional<TPoolTag> poolTag,
    i64 delta,
    bool allowOvercommit)
{
    auto oldCategoryPoolPair = GetCategoryPoolByUsage(state->CategoryPoolPairToUsage);
    TCategoryPoolPair categoryPoolPair = {category, std::move(poolTag)};

    if (state->CategoryPoolPairToUsage.contains(categoryPoolPair) &&
        state->CategoryPoolPairToUsage[categoryPoolPair] + delta != 0)
    {
        state->CategoryPoolPairToUsage[categoryPoolPair] += delta;
        return TError();
    }

    state->CategoryPoolPairToUsage[categoryPoolPair] += delta;

    if (state->CategoryPoolPairToUsage[categoryPoolPair] == 0) {
        state->CategoryPoolPairToUsage.erase(categoryPoolPair);
    }

    auto newCategoryPoolPair = GetCategoryPoolByUsage(state->CategoryPoolPairToUsage);
    if (!newCategoryPoolPair) {
        state->MemoryGuard.Release();
        return TError();
    }

    if ((oldCategoryPoolPair && newCategoryPoolPair && *oldCategoryPoolPair != *newCategoryPoolPair) || !oldCategoryPoolPair) {
        if (allowOvercommit) {
            state->MemoryGuard = TMemoryUsageTrackerGuard::Acquire(
                WithCategory(newCategoryPoolPair->first, newCategoryPoolPair->second),
                std::ssize(state->Reference));
        } else {
            auto guardOrError = TMemoryUsageTrackerGuard::TryAcquire(
                WithCategory(newCategoryPoolPair->first, newCategoryPoolPair->second),
                std::ssize(state->Reference));
            if (!guardOrError.IsOK()) {
                return guardOrError;
            }
            state->MemoryGuard = std::move(guardOrError.Value());
        }
    }

    return TError();
}

EMemoryCategory TNodeMemoryTracker::GetCategoryByUsage(const THashMap<TCategoryPoolPair, i64>& usage)
{
    YT_VERIFY(!usage.empty());

    auto anotherCategory = [&] (EMemoryCategory skipCategory) {
        for (const auto& [categoryPoolPair, _] : usage) {
            if (categoryPoolPair.first != skipCategory) {
                return categoryPoolPair.first;
            }
        }
        YT_ABORT();
    };

    auto containsCategory = [&] (EMemoryCategory category) {
        for (const auto& [categoryPoolPair, _] : usage) {
            if (categoryPoolPair.first == category) {
                return true;
            }
        }
        return false;
    };

    if (usage.size() == 2) {
        if (containsCategory(EMemoryCategory::Unknown)) {
            return anotherCategory(EMemoryCategory::Unknown);
        }
        if (containsCategory(EMemoryCategory::BlockCache)) {
            return anotherCategory(EMemoryCategory::BlockCache);
        }
        return EMemoryCategory::Mixed;
    }

    if (usage.size() == 3) {
        if (containsCategory(EMemoryCategory::Unknown) && containsCategory(EMemoryCategory::BlockCache)) {
            for (const auto& [categoryPoolPair, _] : usage) {
                if (categoryPoolPair.first != EMemoryCategory::Unknown && categoryPoolPair.first != EMemoryCategory::BlockCache) {
                    return categoryPoolPair.first;
                }
            }
        }
        return EMemoryCategory::Mixed;
    }

    return EMemoryCategory::Mixed;

}

std::optional<TPoolTag> TNodeMemoryTracker::GetPoolTagByUsage(const THashMap<TCategoryPoolPair, i64>& usage)
{
    YT_VERIFY(!usage.empty());

    auto resultPool = usage.begin()->first.second;
    for (const auto& [categoryPoolPair, _] : usage) {
        if (categoryPoolPair.second != resultPool) {
            return std::nullopt;
        }
    }
    return resultPool;
}

std::optional<TCategoryPoolPair> TNodeMemoryTracker::GetCategoryPoolByUsage(const THashMap<TCategoryPoolPair, i64>& usage)
{
    if (usage.empty()) {
        return std::nullopt;
    }

    if (usage.size() == 1) {
        return usage.begin()->first;
    }
    return TCategoryPoolPair({GetCategoryByUsage(usage), GetPoolTagByUsage(usage)});
}

typename TNodeMemoryTracker::TPool*
TNodeMemoryTracker::GetOrRegisterPool(const TPoolTag& poolTag)
{
    YT_ASSERT_SPINLOCK_AFFINITY(SpinLock_);

    if (auto it = Pools_.find(poolTag); it != Pools_.end()) {
        return it->second.Get();
    }

    auto pool = New<TPool>();
    pool->Tag = poolTag;
    for (auto category : TEnumTraits<ECategory>::GetDomainValues()) {
        pool->Used[category].store(0);
    }

    Pools_.emplace(poolTag, pool);
    return pool.Get();
}

typename TNodeMemoryTracker::TPool*
TNodeMemoryTracker::GetOrRegisterPool(const std::optional<TPoolTag>& poolTag)
{
    return poolTag ? GetOrRegisterPool(*poolTag) : nullptr;
}

typename TNodeMemoryTracker::TPool*
TNodeMemoryTracker::FindPool(const TPoolTag& poolTag)
{
    YT_ASSERT_SPINLOCK_AFFINITY(SpinLock_);

    auto it = Pools_.find(poolTag);
    return it != Pools_.end() ? it->second.Get() : nullptr;
}

const typename TNodeMemoryTracker::TPool*
TNodeMemoryTracker::FindPool(const TPoolTag& poolTag) const
{
    YT_ASSERT_SPINLOCK_AFFINITY(SpinLock_);

    auto it = Pools_.find(poolTag);
    return it != Pools_.end() ? it->second.Get() : nullptr;
}

Y_FORCE_INLINE void Ref(TNodeMemoryTracker* obj)
{
    obj->Ref();
}

Y_FORCE_INLINE void Ref(const TNodeMemoryTracker* obj)
{
    obj->Ref();
}

Y_FORCE_INLINE void Unref(TNodeMemoryTracker* obj)
{
    obj->Unref();
}

Y_FORCE_INLINE void Unref(const TNodeMemoryTracker* obj)
{
    obj->Unref();
}

////////////////////////////////////////////////////////////////////////////////

IMemoryUsageTrackerPtr WithCategory(
    const INodeMemoryTrackerPtr& memoryTracker,
    EMemoryCategory category,
    std::optional<INodeMemoryTracker::TPoolTag> poolTag)
{
    if (!memoryTracker) {
        return {};
    }

    return memoryTracker->WithCategory(category, std::move(poolTag));
}

////////////////////////////////////////////////////////////////////////////////

INodeMemoryTrackerPtr CreateNodeMemoryTracker(
    i64 totalLimit,
    const TNodeMemoryTrackerConfigPtr& config,
    const std::vector<std::pair<ECategory, i64>>& limits,
    const NLogging::TLogger& logger,
    const NProfiling::TProfiler& profiler,
    const IInvokerPtr& invoker)
{
    return New<TNodeMemoryTracker>(
        totalLimit,
        config,
        limits,
        logger,
        profiler,
        invoker);
}

////////////////////////////////////////////////////////////////////////////////

class TDelayedReferenceHolder
    : public TSharedRangeHolder
{
public:
    TDelayedReferenceHolder(
        TSharedRef underlying,
        TDuration delayBeforeFree,
        IInvokerPtr dtorInvoker)
        : Underlying_(std::move(underlying))
        , DelayBeforeFree_(delayBeforeFree)
        , DtorInvoker_(std::move(dtorInvoker))
    { }

    TSharedRangeHolderPtr Clone(const TSharedRangeHolderCloneOptions& options) override
    {
        if (options.KeepMemoryReferenceTracking) {
            return this;
        }
        return Underlying_.GetHolder()->Clone(options);
    }

    std::optional<size_t> GetTotalByteSize() const override
    {
        return Underlying_.GetHolder()->GetTotalByteSize();
    }

    ~TDelayedReferenceHolder()
    {
        NConcurrency::TDelayedExecutor::Submit(
            BIND([] (TSharedRef reference) {
                reference.ReleaseHolder();
            }, Passed(std::move(Underlying_))),
            DelayBeforeFree_,
            DtorInvoker_);
    }

private:
    TSharedRef Underlying_;
    const TDuration DelayBeforeFree_;
    const IInvokerPtr DtorInvoker_;
};

////////////////////////////////////////////////////////////////////////////////

TSharedRef WrapWithDelayedReferenceHolder(
    TSharedRef reference,
    TDuration delayBeforeFree,
    IInvokerPtr dtorInvoker)
{
    YT_VERIFY(dtorInvoker);

    auto underlyingHolder = reference.GetHolder();
    auto underlyingReference = TSharedRef(reference, std::move(underlyingHolder));
    return TSharedRef(
        reference,
        New<TDelayedReferenceHolder>(std::move(underlyingReference), delayBeforeFree, dtorInvoker));
}

////////////////////////////////////////////////////////////////////////////////

TErrorOr<TSharedRef> TryTrackMemory(
    const INodeMemoryTrackerPtr& tracker,
    EMemoryCategory category,
    TSharedRef reference,
    bool keepExistingTracking)
{
    if (!tracker) {
        return reference;
    }
    return TryTrackMemory(
        tracker->WithCategory(category),
        std::move(reference),
        keepExistingTracking);
}

TSharedRef TrackMemory(
    const INodeMemoryTrackerPtr& tracker,
    EMemoryCategory category,
    TSharedRef reference,
    bool keepExistingTracking)
{
    if (!tracker) {
        return reference;
    }
    return TrackMemory(
        tracker->WithCategory(category),
        std::move(reference),
        keepExistingTracking);
}

TSharedRefArray TrackMemory(
    const INodeMemoryTrackerPtr& tracker,
    EMemoryCategory category,
    TSharedRefArray array,
    bool keepExistingTracking)
{
    if (!tracker) {
        return array;
    }
    return TrackMemory(
        tracker->WithCategory(category),
        std::move(array),
        keepExistingTracking);
}

////////////////////////////////////////////////////////////////////////////////

class TReservingMemoryTracker
    : public IReservingMemoryUsageTracker
{
public:
    TReservingMemoryTracker(
        IMemoryUsageTrackerPtr underlying,
        TCounter memoryUsageCounter)
        : Underlying_(std::move(underlying))
        , MemoryUsageCounter_(std::move(memoryUsageCounter))
    { }

    ~TReservingMemoryTracker()
    {
        Underlying_->Release(UnderlyingAllocatedSize_);
        MemoryUsageCounter_.Increment(-UnderlyingAllocatedSize_);
    }

    TError TryAcquire(i64 size) override
    {
        YT_VERIFY(size >= 0);

        auto guard = Guard(SpinLock_);
        i64 reservedAmount = UnderlyingAllocatedSize_ - AllocatedSize_;
        if (auto toAcquire = size - reservedAmount; toAcquire > 0) {
            auto acquireResult = Underlying_->TryAcquire(toAcquire);
            if (!acquireResult.IsOK()) {
                return acquireResult;
            }
            UnderlyingAllocatedSize_ += toAcquire;
            MemoryUsageCounter_.Increment(toAcquire);
        }

        AllocatedSize_ += size;

        return {};
    }

    TError TryChange(i64 /*size*/) override
    {
        return TError("Setting is not supported for reserve memory tracker");
    }

    bool Acquire(i64 size) override
    {
        YT_VERIFY(size >= 0);

        auto guard = Guard(SpinLock_);
        i64 reservedAmount = UnderlyingAllocatedSize_ - AllocatedSize_;
        bool result = true;
        if (auto toAcquire = size - reservedAmount; toAcquire > 0) {
            result = Underlying_->Acquire(toAcquire);
            UnderlyingAllocatedSize_ += toAcquire;
            MemoryUsageCounter_.Increment(toAcquire);
        }

        AllocatedSize_ += size;
        return result;
    }

    void Release(i64 size) override
    {
        YT_VERIFY(size >= 0);

        auto guard = Guard(SpinLock_);
        AllocatedSize_ -= size;
    }

    void SetLimit(i64 size) override
    {
        Underlying_->SetLimit(size);
    }

    void AdjustLimit(i64 adjustedLimit) override
    {
        Underlying_->AdjustLimit(adjustedLimit);
    }

    i64 GetLimit() const override
    {
        return Underlying_->GetLimit();
    }

    i64 GetUsed() const override
    {
        return Underlying_->GetUsed();
    }

    i64 GetFree() const override
    {
        auto guard = Guard(SpinLock_);
        return Underlying_->GetFree() + UnderlyingAllocatedSize_ - AllocatedSize_;
    }

    bool IsExceeded() const override
    {
        return Underlying_->IsExceeded();
    }

    TError TryReserve(i64 size) override
    {
        auto guard = Guard(SpinLock_);
        auto reserveResult = Underlying_->TryAcquire(size);
        if (reserveResult.IsOK()) {
            UnderlyingAllocatedSize_ += size;
            MemoryUsageCounter_.Increment(size);
        }

        return reserveResult;
    }

    TSharedRef Track(TSharedRef reference, bool keepHolder) override
    {
        return Underlying_->Track(std::move(reference), keepHolder);
    }

    TErrorOr<TSharedRef> TryTrack(TSharedRef reference, bool keepHolder) override
    {
        return Underlying_->TryTrack(std::move(reference), keepHolder);
    }

    void ReleaseUnusedReservation() override
    {
        auto guard = Guard(SpinLock_);
        if (auto releaseAmount = UnderlyingAllocatedSize_ - AllocatedSize_; releaseAmount > 0) {
            Underlying_->Release(releaseAmount);
            MemoryUsageCounter_.Increment(-releaseAmount);
            UnderlyingAllocatedSize_ -= releaseAmount;
        }
    }

private:
    const IMemoryUsageTrackerPtr Underlying_;
    const TCounter MemoryUsageCounter_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, SpinLock_);

    // Amount we allocated from Underlying_.
    i64 UnderlyingAllocatedSize_ = 0;
    // Amount that was allocated by users (UnderlyingAllocatedSize_ >= AllocatedSize_).
    i64 AllocatedSize_ = 0;
};

DEFINE_REFCOUNTED_TYPE(TReservingMemoryTracker)

////////////////////////////////////////////////////////////////////////////////

IReservingMemoryUsageTrackerPtr CreateReservingMemoryUsageTracker(
    IMemoryUsageTrackerPtr underlying,
    TCounter memoryUsageCounter)
{
    return New<TReservingMemoryTracker>(std::move(underlying), std::move(memoryUsageCounter));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
