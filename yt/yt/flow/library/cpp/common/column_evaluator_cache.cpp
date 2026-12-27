#include "column_evaluator_cache.h"

#include <yt/yt/library/query/engine_api/column_evaluator.h>
#include <yt/yt/library/query/engine_api/config.h>

#include <library/cpp/containers/insert_only_concurrent_cache/cache.h>

#include <mutex>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

using namespace NQueryClient;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

class TFastColumnEvaluatorCache
    : public IColumnEvaluatorCache
{
public:
    TColumnEvaluatorPtr Find(const TTableSchemaPtr& schema) override
    {
        return Cache_.FindOrInsert(schema, [&] {
            return GetUnderlying()->Find(schema);
        });
    }

    void Configure(const TColumnEvaluatorCacheDynamicConfigPtr& config) override
    {
        GetUnderlying()->Configure(config);
    }

    i64 GetSize() const override
    {
        return GetUnderlying()->GetSize();
    }

private:
    mutable std::once_flag InitializeUnderlyingOnce_;
    mutable IColumnEvaluatorCachePtr Underlying_;

    TInsertOnlyConcurrentCache<TTableSchemaPtr, TColumnEvaluatorPtr> Cache_;

    const IColumnEvaluatorCachePtr& GetUnderlying() const
    {
        // Expression-free validation must also work in binaries without the query engine.
        std::call_once(InitializeUnderlyingOnce_, [this] {
            Underlying_ = CreateColumnEvaluatorCache(New<TColumnEvaluatorCacheConfig>());
        });
        return Underlying_;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFastColumnEvaluatorCacheHolder
{
    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock);
    TWeakPtr<IColumnEvaluatorCache> Cache;
};

////////////////////////////////////////////////////////////////////////////////

IColumnEvaluatorCachePtr CreateFastColumnEvaluatorCache()
{
    static TFastColumnEvaluatorCacheHolder Holder;

    {
        auto guard = Guard(Holder.Lock);
        if (auto cache = Holder.Cache.Lock()) {
            return cache;
        }
    }

    IColumnEvaluatorCachePtr cache = New<TFastColumnEvaluatorCache>();

    {
        auto guard = Guard(Holder.Lock);
        Holder.Cache = cache;
    }

    return cache;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
