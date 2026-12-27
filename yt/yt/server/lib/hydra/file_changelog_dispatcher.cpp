#include "file_changelog_dispatcher.h"

#include "private.h"
#include "unbuffered_file_changelog.h"
#include "file_changelog.h"
#include "config.h"

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/memory_usage_tracker.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/library/profiling/sensor.h>

#include <atomic>

namespace NYT::NHydra {

using namespace NConcurrency;
using namespace NHydra::NProto;
using namespace NProfiling;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = HydraLogger;

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TFileChangelogDispatcher)
DECLARE_REFCOUNTED_CLASS(TFileChangelogQueue)
DECLARE_REFCOUNTED_CLASS(TFileChangelog)

IFileChangelogPtr CreateFileChangelog(
    int id,
    TFileChangelogDispatcherPtr dispatcher,
    TFileChangelogConfigPtr config,
    IUnbufferedFileChangelogPtr unbufferedChangelog);

////////////////////////////////////////////////////////////////////////////////

class TFileChangelogQueue
    : public TRefCounted
{
public:
    TFileChangelogQueue(
        IUnbufferedFileChangelogPtr changelog,
        const TProfiler& profiler,
        const IInvokerPtr& invoker)
        : Changelog_(std::move(changelog))
        , Profiler_(profiler)
        , Invoker_(NConcurrency::CreateBoundedConcurrencyInvoker(invoker, 1))
        , ProcessQueueCallback_(BIND_NO_PROPAGATE(&TFileChangelogQueue::Process, MakeWeak(this)))
        , FlushedRecordCount_(Changelog_->GetRecordCount())
        , ChangelogReadIOTimer_(Profiler_.Timer("/changelog_read_io_time"))
        , ChangelogReadCopyTimer_(Profiler_.Timer("/changelog_read_copy_time"))
        , ChangelogFlushIOTimer_(Profiler_.Timer("/changelog_flush_io_time"))
    { }

    ~TFileChangelogQueue()
    {
        YT_TLOG_DEBUG("Changelog queue destroyed")
            .With("Path", Changelog_->GetFileName());
    }

    const IUnbufferedFileChangelogPtr& GetChangelog()
    {
        return Changelog_;
    }

    TFuture<void> AsyncAppend(TRange<TSharedRef> records, i64 byteSize)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto guard = WriterGuard(SpinLock_);

        for (const auto& record : records) {
            AppendQueue_.push_back(record);
        }

        AppendQueueByteSize_.fetch_add(byteSize, std::memory_order::relaxed);
        AppendQueueEmpty_.store(false);

        YT_VERIFY(FlushPromise_);
        return FlushPromise_;
    }

    TFuture<void> AsyncFlush()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto guard = WriterGuard(SpinLock_);

        if (FlushQueue_.empty() && AppendQueue_.empty()) {
            return OKFuture;
        }

        FlushForced_.store(true);
        return FlushPromise_;
    }


    bool HasPendingFlushes()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        const auto& config = Changelog_->GetConfig();

        if (!AppendQueueEmpty_.load()) {
            if (AppendQueueByteSize_.load(std::memory_order::relaxed) >= config->DataFlushSize) {
                return true;
            }

            if (config->FlushPeriod == TDuration::Zero()) {
                return true;
            }

            if (LastFlushed_.load(std::memory_order::relaxed) + NProfiling::DurationToCpuDuration(config->FlushPeriod) <  NProfiling::GetCpuInstant()) {
                return true;
            }
        }

        if (FlushForced_.load()) {
            return true;
        }

        return false;
    }

    bool HasUnflushedRecords()
    {
        YT_ASSERT_THREAD_AFFINITY(SyncThread);

        return !AppendQueue_.empty() || !FlushQueue_.empty();
    }

    void Truncate(int recordCount)
    {
        YT_ASSERT_THREAD_AFFINITY(SyncThread);

        YT_VERIFY(!HasUnflushedRecords());
        YT_VERIFY(FlushedRecordCount_ >= recordCount);
        FlushedRecordCount_ = recordCount;
    }

    std::vector<TSharedRef> Read(int firstRecordId, int maxRecords, i64 maxBytes)
    {
        YT_ASSERT_THREAD_AFFINITY(SyncThread);

        std::optional<TEventTimerGuard> readIOTimerGuard(ChangelogReadIOTimer_);

        std::vector<TSharedRef> records;
        int currentRecordId = firstRecordId;
        int needRecords = maxRecords;
        i64 needBytes = maxBytes;

        auto appendRecord = [&] (TSharedRef record) {
            --needRecords;
            ++currentRecordId;
            needBytes -= record.Size();
            records.push_back(std::move(record));
        };

        auto needMore = [&] {
            return needRecords > 0 && needBytes > 0;
        };

        while (needMore()) {
            auto someRecords = Changelog_->Read(
                currentRecordId,
                needRecords,
                // Recall that the underlying changelog works in terms of raw bytes (including headers and padding).
                // Try to avoid reading too few bytes and thus making too many requests at the very end.
                std::max(needBytes, 256_KBs));

            if (someRecords.empty()) {
                if (needMore()) {
                    // If more records are still needed, try to fetch these from memory.
                    readIOTimerGuard.reset();
                    TEventTimerGuard readCopyTimerGuard(ChangelogReadCopyTimer_);

                    std::optional<int> firstCopiedRecordId;
                    std::optional<int> lastCopiedRecordId;

                    auto lockGuard = ReaderGuard(SpinLock_);

                    auto readFromMemory = [&] (const std::vector<TSharedRef>& memoryRecords, int firstMemoryRecordId) {
                        int memoryIndex = currentRecordId - firstMemoryRecordId;
                        while (needMore() && memoryIndex >= 0 && memoryIndex < std::ssize(memoryRecords)) {
                            if (!firstCopiedRecordId) {
                                firstCopiedRecordId = currentRecordId;
                            }
                            lastCopiedRecordId = currentRecordId;
                            appendRecord(memoryRecords[memoryIndex++]);
                        }
                    };

                    readFromMemory(FlushQueue_, FlushedRecordCount_);
                    readFromMemory(AppendQueue_, FlushedRecordCount_ + std::ssize(FlushQueue_));

                    YT_TLOG_DEBUG_IF(firstCopiedRecordId, "Changelog records copied from memory")
                        .WithFormat("RecordIds", "%v-%v", *firstCopiedRecordId, *lastCopiedRecordId);
                }
                break;
            }

            for (auto&& record : someRecords) {
                appendRecord(record);
                if (!needMore()) {
                    break;
                }
            }
        }

        return records;
    }

    NIO::TReadRequest MakeChunkFragmentReadRequest(
        const NIO::TChunkFragmentDescriptor& fragmentDescriptor)
    {
        return Changelog_->MakeChunkFragmentReadRequest(fragmentDescriptor);
    }

    const IInvokerPtr& GetInvoker()
    {
        return Invoker_;
    }

    void Wakeup()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        // NB: seq_cst pairs with the store in #Process; a stale true here would lose the wakeup.
        if (ProcessQueueCallbackPending_.load()) {
            return;
        }

        if (!HasPendingFlushes()) {
            ScheduleFlushDeadlineWakeup();
            return;
        }

        if (ProcessQueueCallbackPending_.exchange(true)) {
            return;
        }

        GetInvoker()->Invoke(ProcessQueueCallback_);
    }

    void Process()
    {
        YT_ASSERT_THREAD_AFFINITY(SyncThread);

        ProcessQueueCallbackPending_.store(false);

        if (HasPendingFlushes()) {
            SyncFlush();
        }

        // Wakeup skips arming while Process is pending.
        Wakeup();
    }

private:
    const IUnbufferedFileChangelogPtr Changelog_;
    const TProfiler Profiler_;
    const IInvokerPtr Invoker_;
    const TClosure ProcessQueueCallback_;

    //! Number of records flushed to the underlying sync changelog.
    int FlushedRecordCount_ = 0;

    //! The total size of records in #AppendQueue_.
    std::atomic<i64> AppendQueueByteSize_ = 0;

    //! True if #AppendQueue_ is empty.
    std::atomic<bool> AppendQueueEmpty_ = true;

    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, SpinLock_);

    //! These records are currently being flushed to the underlying sync changelog and
    //! immediately follow the flushed part.
    std::vector<TSharedRef> FlushQueue_;
    //! Newly appended records go here. These records immediately follow the flush part.
    std::vector<TSharedRef> AppendQueue_;

    TPromise<void> FlushPromise_ = NewPromise<void>();

    std::atomic<bool> FlushForced_ = false;
    std::atomic<NProfiling::TCpuInstant> LastFlushed_ = GetCpuInstant();
    std::atomic<bool> ProcessQueueCallbackPending_ = false;
    std::atomic<bool> FlushDeadlineWakeupArmed_ = false;

    TEventTimer ChangelogReadIOTimer_;
    TEventTimer ChangelogReadCopyTimer_;
    TEventTimer ChangelogFlushIOTimer_;

    DECLARE_THREAD_AFFINITY_SLOT(SyncThread);


    void ScheduleFlushDeadlineWakeup()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (AppendQueueEmpty_.load() ||
            FlushDeadlineWakeupArmed_.load() ||
            FlushDeadlineWakeupArmed_.exchange(true))
        {
            return;
        }

        // LastFlushed_ only grows: the wakeup is never late, and an early one just rearms.
        // The slack covers TDelayedExecutor firing up to its coalescing interval early.
        constexpr auto DeadlineSlack = TDuration::MicroSeconds(100);
        auto deadline = LastFlushed_.load(std::memory_order::relaxed) + DurationToCpuDuration(Changelog_->GetConfig()->FlushPeriod);
        auto delay = CpuDurationToDuration(std::max<TCpuDuration>(deadline - GetCpuInstant(), 0)) + DeadlineSlack;
        TDelayedExecutor::Submit(
            BIND_NO_PROPAGATE(&TFileChangelogQueue::OnFlushDeadline, MakeWeak(this)),
            delay,
            Invoker_);
    }

    void OnFlushDeadline()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        FlushDeadlineWakeupArmed_.store(false);
        Wakeup();
    }

    void SyncFlush()
    {
        YT_ASSERT_THREAD_AFFINITY(SyncThread);

        TPromise<void> flushPromise;
        {
            auto guard = WriterGuard(SpinLock_);

            YT_VERIFY(FlushQueue_.empty());
            FlushQueue_.swap(AppendQueue_);

            AppendQueueByteSize_.store(0, std::memory_order::relaxed);
            AppendQueueEmpty_.store(true);

            YT_VERIFY(FlushPromise_);
            flushPromise = FlushPromise_;
            FlushPromise_ = NewPromise<void>();

            FlushForced_.store(false);
        }

        TError error;
        if (!FlushQueue_.empty()) {
            TEventTimerGuard guard(ChangelogFlushIOTimer_);
            try {
                Changelog_->Append(FlushedRecordCount_, FlushQueue_);
                Changelog_->Flush(/*withIndex*/ false);
                LastFlushed_.store(NProfiling::GetCpuInstant(), std::memory_order::relaxed);
            } catch (const std::exception& ex) {
                error = ex;
            }
        }

        {
            auto guard = WriterGuard(SpinLock_);
            FlushedRecordCount_ += FlushQueue_.size();
            FlushQueue_.clear();
        }

        flushPromise.Set(error);
    }
};

DEFINE_REFCOUNTED_TYPE(TFileChangelogQueue)

////////////////////////////////////////////////////////////////////////////////

class TFileChangelogDispatcher
    : public IFileChangelogDispatcher
{
public:
    TFileChangelogDispatcher(
        NIO::IIOEnginePtr ioEngine,
        IMemoryUsageTrackerPtr indexMemoryUsageTracker,
        std::string threadName,
        TProfiler profiler)
        : IOEngine_(std::move(ioEngine))
        , IndexMemoryUsageTracker_(std::move(indexMemoryUsageTracker))
        , ActionQueue_(New<TActionQueue>(std::move(threadName)))
        , Profiler_(std::move(profiler))
        , RecordCounter_(Profiler_.Counter("/records"))
        , ByteCounter_(Profiler_.Counter("/bytes"))
        , QueueCountGauge_(Profiler_.Gauge("/queue_count"))
        , ChangelogTruncateIOTimer_(Profiler_.Timer("/changelog_truncate_io_time"))
        , ChangelogCloseIOTimer_(Profiler_.Timer("/changelog_close_io_time"))
        , ChangelogReadRecordCountGauge_(Profiler_.Gauge("/changelog_read_record_count"))
        , ChangelogReadSizeGauge_(Profiler_.Gauge("/changelog_read_size"))
    { }

    ~TFileChangelogDispatcher()
    {
        ActionQueue_->Shutdown();
    }

    IInvokerPtr GetInvoker() override
    {
        return ActionQueue_->GetInvoker();
    }

    TFuture<IFileChangelogPtr> CreateChangelog(
        int id,
        const std::string& path,
        const TChangelogMeta& meta,
        const TFileChangelogConfigPtr& config,
        TFileChangelogCreateOptions options) override
    {
        return BIND(&TFileChangelogDispatcher::DoCreateChangelog, MakeStrong(this))
            .AsyncVia(GetInvoker())
            .Run(id, path, meta, config, std::move(options))
            .ToUncancelable();
    }

    TFuture<IFileChangelogPtr> OpenChangelog(
        int id,
        const std::string& path,
        const TFileChangelogConfigPtr& config) override
    {
        return BIND(&TFileChangelogDispatcher::DoOpenChangelog, MakeStrong(this))
            .AsyncVia(GetInvoker())
            .Run(id, path, config)
            .ToUncancelable();
    }

    TFuture<void> FlushChangelogs() override
    {
        return BIND(&TFileChangelogDispatcher::DoFlushChangelogs, MakeStrong(this))
            .AsyncVia(GetInvoker())
            .Run()
            .ToUncancelable();
    }


    TFileChangelogQueuePtr CreateQueue(IUnbufferedFileChangelogPtr changelog)
    {
        return New<TFileChangelogQueue>(std::move(changelog), Profiler_, GetInvoker());
    }

    void RegisterQueue(const TFileChangelogQueuePtr& queue)
    {
        queue->GetInvoker()->Invoke(BIND(&TFileChangelogDispatcher::DoRegisterQueue, MakeStrong(this), queue));
    }

    void UnregisterQueue(const TFileChangelogQueuePtr& queue)
    {
        queue->GetInvoker()->Invoke(BIND(&TFileChangelogDispatcher::DoUnregisterQueue, MakeStrong(this), queue));
    }

    TFuture<void> AppendToQueue(const TFileChangelogQueuePtr& queue, TRange<TSharedRef> records, i64 byteSize)
    {
        auto result = queue->AsyncAppend(records, byteSize);
        queue->Wakeup();
        RecordCounter_.Increment(records.Size());
        ByteCounter_.Increment(byteSize);
        return result;
    }

    TFuture<std::vector<TSharedRef>> ReadFromQueue(
        TFileChangelogQueuePtr queue,
        int firstRecordId,
        int maxRecords,
        i64 maxBytes)
    {
        return BIND(&TFileChangelogDispatcher::DoReadFromQueue, MakeStrong(this))
            .AsyncVia(queue->GetInvoker())
            .Run(std::move(queue), firstRecordId, maxRecords, maxBytes);
    }

    TFuture<void> FlushQueue(const TFileChangelogQueuePtr& queue)
    {
        auto result = queue->AsyncFlush();
        queue->Wakeup();
        return result;
    }

    TFuture<void> ForceFlushQueue(const TFileChangelogQueuePtr& queue)
    {
        auto result = queue->AsyncFlush();
        queue->GetInvoker()->Invoke(BIND(&TFileChangelogQueue::Process, queue));
        return result;
    }

    TFuture<void> TruncateQueue(const TFileChangelogQueuePtr& queue, int recordCount)
    {
        return BIND(&TFileChangelogDispatcher::DoTruncateQueue, MakeStrong(this))
            .AsyncVia(queue->GetInvoker())
            .Run(queue, recordCount);
    }

    TFuture<void> CloseQueue(const TFileChangelogQueuePtr& queue)
    {
        return BIND(&TFileChangelogDispatcher::DoCloseQueue, MakeStrong(this))
            .AsyncVia(queue->GetInvoker())
            .Run(queue);
    }

    TFuture<void> FinishQueue(const TFileChangelogQueuePtr& queue)
    {
        return BIND(&TFileChangelogDispatcher::DoFinishQueue, MakeStrong(this))
            .AsyncVia(queue->GetInvoker())
            .Run(queue);
    }

private:
    const NIO::IIOEnginePtr IOEngine_;
    const IMemoryUsageTrackerPtr IndexMemoryUsageTracker_;

    const TActionQueuePtr ActionQueue_;

    const TProfiler Profiler_;

    THashSet<TFileChangelogQueuePtr> Queues_;

    TCounter RecordCounter_;
    TCounter ByteCounter_;
    TGauge QueueCountGauge_;
    TEventTimer ChangelogTruncateIOTimer_;
    TEventTimer ChangelogCloseIOTimer_;
    TGauge ChangelogReadRecordCountGauge_;
    TGauge ChangelogReadSizeGauge_;

    void DoRegisterQueue(const TFileChangelogQueuePtr& queue)
    {
        InsertOrCrash(Queues_, queue);
        ProfileQueues();

        YT_TLOG_DEBUG("Changelog queue registered")
            .With("Path", queue->GetChangelog()->GetFileName());

        // See wakeup.
        queue->Process();
    }

    void DoUnregisterQueue(const TFileChangelogQueuePtr& queue)
    {
        YT_VERIFY(!queue->HasUnflushedRecords());

        EraseOrCrash(Queues_, queue);
        ShrinkHashTable(Queues_);
        ProfileQueues();

        YT_TLOG_DEBUG("Changelog queue unregistered")
            .With("Path", queue->GetChangelog()->GetFileName());
    }

    void ProfileQueues()
    {
        QueueCountGauge_.Update(Queues_.size());
    }

    std::vector<TSharedRef> DoReadFromQueue(
        const TFileChangelogQueuePtr& queue,
        int firstRecordId,
        int maxRecords,
        i64 maxBytes)
    {
        auto records = queue->Read(firstRecordId, maxRecords, maxBytes);

        ChangelogReadRecordCountGauge_.Update(records.size());
        ChangelogReadSizeGauge_.Update(GetByteSize(records));

        return records;
    }

    void DoTruncateQueue(
        const TFileChangelogQueuePtr& queue,
        int recordCount)
    {
        YT_VERIFY(!queue->HasUnflushedRecords());

        TEventTimerGuard guard(ChangelogTruncateIOTimer_);
        const auto& changelog = queue->GetChangelog();
        changelog->Truncate(recordCount);
        queue->Truncate(recordCount);
    }

    void DoCloseQueue(const TFileChangelogQueuePtr& queue)
    {
        YT_VERIFY(!queue->HasUnflushedRecords());

        TEventTimerGuard guard(ChangelogCloseIOTimer_);
        const auto& changelog = queue->GetChangelog();
        changelog->Close();
    }

    void DoFinishQueue(const TFileChangelogQueuePtr& queue)
    {
        YT_VERIFY(!queue->HasUnflushedRecords());

        TEventTimerGuard guard(ChangelogCloseIOTimer_);
        const auto& changelog = queue->GetChangelog();
        changelog->Flush(/*withIndex*/ true);
    }

    IFileChangelogPtr DoCreateChangelog(
        int id,
        const std::string& path,
        const TChangelogMeta& meta,
        const TFileChangelogConfigPtr& config,
        const TFileChangelogCreateOptions& options)
    {
        auto unbufferedChangelog = CreateUnbufferedFileChangelog(
            IOEngine_,
            path,
            config,
            {
                .MemoryUsageTracker = IndexMemoryUsageTracker_,
                .WorkloadDescriptor = options.WorkloadDescriptor,
            });
        unbufferedChangelog->Create(meta);
        return CreateFileChangelog(id, this, config, unbufferedChangelog);
    }

    IFileChangelogPtr DoOpenChangelog(
        int id,
        const std::string& path,
        const TFileChangelogConfigPtr& config)
    {
        auto unbufferedChangelog = CreateUnbufferedFileChangelog(
            IOEngine_,
            path,
            config,
            {
                .MemoryUsageTracker = IndexMemoryUsageTracker_,
                // TODO(krock21): Propagate the actual open-path workload descriptor
                // instead of falling back to UserBatch here.
                .WorkloadDescriptor = TWorkloadDescriptor(EWorkloadCategory::UserBatch),
            });
        unbufferedChangelog->Open();
        return CreateFileChangelog(id, this, config, unbufferedChangelog);
    }

    TFuture<void> DoFlushChangelogs()
    {
        std::vector<TFuture<void>> flushResults;
        flushResults.reserve(Queues_.size());
        for (const auto& queue : Queues_) {
            flushResults.push_back(queue->AsyncFlush());
            queue->Wakeup();
        }
        return AllSucceeded(std::move(flushResults));
    }
};

DEFINE_REFCOUNTED_TYPE(TFileChangelogDispatcher)

////////////////////////////////////////////////////////////////////////////////

class TFileChangelog
    : public IFileChangelog
{
public:
    TFileChangelog(
        int id,
        TFileChangelogDispatcherPtr dispatcher,
        TFileChangelogConfigPtr config,
        IUnbufferedFileChangelogPtr unbufferedChangelog)
        : Id_(id)
        , Dispatcher_(std::move(dispatcher))
        , Config_(std::move(config))
        , Queue_(Dispatcher_->CreateQueue(std::move(unbufferedChangelog)))
        , RecordCount_(Queue_->GetChangelog()->GetRecordCount())
        , DataSize_(Queue_->GetChangelog()->GetDataSize())
    {
        Dispatcher_->RegisterQueue(Queue_);
    }

    ~TFileChangelog()
    {
        YT_TLOG_DEBUG("Destroying changelog queue")
            .With("Path", Queue_->GetChangelog()->GetFileName());
        YT_UNUSED_FUTURE(Close());
        Dispatcher_->UnregisterQueue(Queue_);
    }

    int GetId() const override
    {
        return Id_;
    }

    int GetRecordCount() const override
    {
        return RecordCount_;
    }

    i64 GetDataSize() const override
    {
        return DataSize_;
    }

    i64 EstimateWriteSize(i64 payloadSize) const override
    {
        return static_cast<i64>(Queue_->GetChangelog()->GetWriteAmplificationRatio() * payloadSize);
    }

    i64 EstimateReadSize(
        int /*firstRecordId*/,
        int /*maxRecords*/,
        i64 maxBytes) const override
    {
        // TODO(babenko): Provide a more precise estimate based on the requested record range.
        // For now use the total changelog size as the read guess.
        return std::min(maxBytes, GetDataSize());
    }

    const TChangelogMeta& GetMeta() const override
    {
        return Queue_->GetChangelog()->GetMeta();
    }

    TFuture<void> Append(TRange<TSharedRef> records) override
    {
        i64 byteSize = GetByteSize(records);
        RecordCount_ += records.Size();
        DataSize_ += byteSize;
        return Dispatcher_->AppendToQueue(Queue_, records, byteSize);
    }

    TFuture<void> Flush() override
    {
        return Dispatcher_->FlushQueue(Queue_);
    }

    TFuture<std::vector<TSharedRef>> Read(
        int firstRecordId,
        int maxRecords,
        i64 maxBytes) const override
    {
        YT_VERIFY(firstRecordId >= 0);
        YT_VERIFY(maxRecords >= 0);
        YT_VERIFY(maxBytes >= 0);
        return Dispatcher_->ReadFromQueue(
            Queue_,
            firstRecordId,
            maxRecords,
            maxBytes);
    }

    NIO::TReadRequest MakeChunkFragmentReadRequest(
        const NIO::TChunkFragmentDescriptor& fragmentDescriptor) override
    {
        return Queue_->MakeChunkFragmentReadRequest(fragmentDescriptor);
    }

    TFuture<void> Truncate(int recordCount) override
    {
        YT_VERIFY(recordCount <= RecordCount_);
        RecordCount_ = recordCount;

        // NB: Ignoring the result seems fine since the changelog
        // will propagate any possible error as the result of all further calls.
        YT_UNUSED_FUTURE(Dispatcher_->ForceFlushQueue(Queue_));
        return Dispatcher_->TruncateQueue(Queue_, recordCount);
    }

    TFuture<void> Close() override
    {
        // NB: See #Truncate above.
        YT_UNUSED_FUTURE(Dispatcher_->ForceFlushQueue(Queue_));
        return Dispatcher_->CloseQueue(Queue_);
    }

    TFuture<void> Finish() override
    {
        // NB: See #Truncate above.
        YT_UNUSED_FUTURE(Dispatcher_->ForceFlushQueue(Queue_));
        return Dispatcher_->FinishQueue(Queue_);
    }

private:
    const int Id_;
    const TFileChangelogDispatcherPtr Dispatcher_;
    const TFileChangelogConfigPtr Config_;

    const TFileChangelogQueuePtr Queue_;

    std::atomic<int> RecordCount_;
    std::atomic<i64> DataSize_;
};

DEFINE_REFCOUNTED_TYPE(TFileChangelog)

IFileChangelogPtr CreateFileChangelog(
    int id,
    TFileChangelogDispatcherPtr dispatcher,
    TFileChangelogConfigPtr config,
    IUnbufferedFileChangelogPtr unbufferedChangelog)
{
    return New<TFileChangelog>(
        id,
        std::move(dispatcher),
        std::move(config),
        std::move(unbufferedChangelog));
}

////////////////////////////////////////////////////////////////////////////////

IFileChangelogDispatcherPtr CreateFileChangelogDispatcher(
    NIO::IIOEnginePtr ioEngine,
    IMemoryUsageTrackerPtr indexMemoryUsageTracker,
    std::string threadName,
    TProfiler profiler)
{
    return New<TFileChangelogDispatcher>(
        std::move(ioEngine),
        std::move(indexMemoryUsageTracker),
        std::move(threadName),
        std::move(profiler));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHydra
