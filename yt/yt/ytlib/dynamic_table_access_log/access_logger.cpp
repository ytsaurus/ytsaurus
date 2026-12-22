#include "access_logger.h"

#include "config.h"
#include "private.h"

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/logging/fluent_log.h>

#include <yt/yt/core/misc/sync_expiring_cache.h>

#include <util/digest/multi.h>

////////////////////////////////////////////////////////////////////////////////

template <>
struct THash<NYT::NDynamicTableAccessLog::TAccessLogRecord>
{
    size_t operator()(const NYT::NDynamicTableAccessLog::TAccessLogRecord& record) const
    {
        return MultiHash(record.User, record.TableId, record.TablePath, record.Method);
    }
};

////////////////////////////////////////////////////////////////////////////////

namespace NYT::NDynamicTableAccessLog {

using namespace NConcurrency;
using namespace NLogging;

////////////////////////////////////////////////////////////////////////////////

class TAccessLogger
    : public IAccessLogger
{
public:
    TAccessLogger(TAccessLoggerConfigPtr config, TRecordWriter recordWriter)
        : Enabled_(config->Enable)
        , RecordWriter_(std::move(recordWriter))
        , ActionQueue_(New<TActionQueue>("AccessLogger"))
        , DeduplicationCache_(New<TDeduplicationCache>(
            config->DeduplicationPeriod,
            ActionQueue_->GetInvoker()))
    { }

    bool IsEnabled() const override
    {
        return Enabled_.load(std::memory_order::relaxed);
    }

    void LogAccess(const TAccessLogRecord& record) override
    {
        if (DeduplicationCache_->Find(record)) {
            return;
        }

        if (!DeduplicationCache_->Put(record, std::monostate())) {
            RecordWriter_(record);
        }
    }

    void Reconfigure(const TAccessLoggerConfigPtr& config) override
    {
        Enabled_.store(config->Enable, std::memory_order::relaxed);

        DeduplicationCache_->SetExpirationTimeout(config->DeduplicationPeriod);
    }

private:
    using TDeduplicationCache = TSyncExpiringCache<TAccessLogRecord, std::monostate>;

    std::atomic<bool> Enabled_;

    const TRecordWriter RecordWriter_;
    const TActionQueuePtr ActionQueue_;
    const TIntrusivePtr<TDeduplicationCache> DeduplicationCache_;
};

////////////////////////////////////////////////////////////////////////////////

IAccessLoggerPtr CreateAccessLogger(TAccessLoggerConfigPtr config, TRecordWriter recordWriter)
{
    return New<TAccessLogger>(std::move(config), std::move(recordWriter));
}

IAccessLoggerPtr CreateAccessLogger(TAccessLoggerConfigPtr config)
{
    return CreateAccessLogger(
        std::move(config),
        BIND([] (const TAccessLogRecord& record) {
            LogStructuredEventFluently(AccessLogger(), ELogLevel::Info)
                .Item("user").Value(record.User)
                .Item("method").Value(record.Method)
                .Item("id").Value(record.TableId)
                .Item("path").Value(record.TablePath);
        }));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDynamicTableAccessLog
