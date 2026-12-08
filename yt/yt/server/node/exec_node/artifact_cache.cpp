#include "artifact_cache.h"

#include "artifact.h"
#include "bootstrap.h"
#include "pending_downloads_tracker.h"
#include "private.h"

#include <yt/yt/server/node/data_node/blob_chunk.h>
#include <yt/yt/server/node/data_node/blob_reader_cache.h>
#include <yt/yt/server/node/data_node/chunk_store.h>
#include <yt/yt/server/node/data_node/config.h>
#include <yt/yt/server/node/data_node/location.h>
#include <yt/yt/server/node/data_node/master_connector.h>
#include <yt/yt/server/node/data_node/private.h>

#include <yt/yt/server/node/cluster_node/config.h>
#include <yt/yt/server/node/cluster_node/dynamic_config_manager.h>
#include <yt/yt/server/node/cluster_node/master_connector.h>

#include <yt/yt/server/lib/exec_node/config.h>

#include <yt/yt/server/lib/io/chunk_file_reader.h>
#include <yt/yt/server/lib/io/chunk_file_writer.h>
#include <yt/yt/server/lib/io/io_tracker.h>
#include <yt/yt/server/lib/io/public.h>

#include <yt/yt/ytlib/chunk_client/block_fetcher.h>
#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_host.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_memory_manager.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>
#include <yt/yt/ytlib/chunk_client/client_block_cache.h>
#include <yt/yt/ytlib/chunk_client/data_slice_descriptor.h>
#include <yt/yt/ytlib/chunk_client/data_source.h>
#include <yt/yt/ytlib/chunk_client/deferred_chunk_meta.h>
#include <yt/yt/ytlib/chunk_client/dispatcher.h>
#include <yt/yt/ytlib/chunk_client/parallel_reader_memory_manager.h>
#include <yt/yt/ytlib/chunk_client/replication_reader.h>

#include <yt/yt/ytlib/file_client/file_chunk_reader.h>

#include <yt/yt/ytlib/hydra/peer_channel.h>

#include <yt/yt/ytlib/table_client/helpers.h>
#include <yt/yt/ytlib/table_client/schemaless_multi_chunk_reader.h>

#include <yt/yt/client/formats/config.h>
#include <yt/yt/client/formats/format.h>

#include <yt/yt/client/api/config.h>

#include <yt/yt/client/chunk_client/helpers.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/client/table_client/adapters.h>
#include <yt/yt/client/table_client/name_table.h>

#include <yt/yt/client/misc/io_tags.h>

#include <yt/yt_proto/yt/client/chunk_client/proto/chunk_meta.pb.h>

#include <yt/yt/core/actions/callback.h>
#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/async_stream.h>
#include <yt/yt/core/concurrency/async_stream_helpers.h>
#include <yt/yt/core/concurrency/scheduler.h>
#include <yt/yt/core/concurrency/thread_affinity.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/serialize.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>
#include <library/cpp/yt/memory/non_null_ptr.h>
#include <library/cpp/yt/memory/ref.h>

#include <util/generic/algorithm.h>

#include <util/random/random.h>

namespace NYT::NExecNode {

using namespace NYTree;
using namespace NYson;
using namespace NChunkClient;
using namespace NNode;
using namespace NIO;
using namespace NObjectClient;
using namespace NFileClient;
using namespace NNodeTrackerClient;
using namespace NTableClient;
using namespace NClusterNode;
using namespace NRpc;
using namespace NChunkClient::NProto;
using namespace NConcurrency;
using namespace NApi;
using namespace NFormats;
using namespace NLogging;
using namespace NTracing;
using namespace NProfiling;

using NChunkClient::TDataSliceDescriptor;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ExecNodeLogger;
static const int TableArtifactBufferRowCount = 10000;

////////////////////////////////////////////////////////////////////////////////

class TSessionCounterGuard
{
public:
    explicit TSessionCounterGuard(TChunkLocationBasePtr location)
        : Location_(std::move(location))
    {
        Location_->UpdateSessionCount(ESessionType::User, +1);
    }

    TSessionCounterGuard(TSessionCounterGuard&& other) = default;

    ~TSessionCounterGuard()
    {
        if (Location_) {
            Location_->UpdateSessionCount(ESessionType::User, -1);
        }
    }

private:
    TChunkLocationBasePtr Location_;
};

////////////////////////////////////////////////////////////////////////////////

class TThrottlingOutput
    : public IOutputStream
{
public:
    TThrottlingOutput(
        IOutputStream* underlying,
        IThroughputThrottlerPtr throttler)
        : Underlying_(underlying)
        , Throttler_(std::move(throttler))
    { }

private:
    IOutputStream* const Underlying_;
    const IThroughputThrottlerPtr Throttler_;

    void Throttle(i64 amount)
    {
        WaitFor(Throttler_->Throttle(amount))
            .ThrowOnError();
    }

    void DoWrite(const void* buf, size_t len) override
    {
        Throttle(len);
        Underlying_->Write(buf, len);
    }

    void DoWriteV(const TPart* parts, size_t count) override
    {
        i64 totalSize = 0;
        for (size_t index = 0; index < count; ++index) {
            totalSize += parts[index].len;
        }
        Throttle(totalSize);
        Underlying_->Write(parts, count);
    }

    void DoFlush() override
    {
        Underlying_->Flush();
    }

    void DoFinish() override
    {
        Underlying_->Finish();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TErrorInterceptingOutput
    : public IOutputStream
{
public:
    TErrorInterceptingOutput(
        TChunkLocationBasePtr location,
        std::unique_ptr<IOutputStream> underlying,
        bool testLocationDisable,
        std::function<void()> cleanup)
        : Location_(std::move(location))
        , Underlying_(std::move(underlying))
        , TestLocationDisabling_(testLocationDisable)
        , Cleanup_(std::move(cleanup))
    { }

private:
    const TChunkLocationBasePtr Location_;
    const std::unique_ptr<IOutputStream> Underlying_;
    const bool TestLocationDisabling_ = false;
    const std::function<void()> Cleanup_;

    template <class... TArgs>
    void Check(
        void(IOutputStream::*Method)(TArgs...),
        TArgs... args)
    {
        if (!Location_->IsEnabled()) {
            THROW_ERROR_EXCEPTION(Location_->GetLocationDisableError());
        }

        try {
            if (TestLocationDisabling_) {
                THROW_ERROR_EXCEPTION("Test cache location disabling");
            }
            (*Underlying_.*Method)(args...);
        } catch (const std::exception& ex) {
            Cleanup_();
            Location_->ScheduleDisable(ex);
            THROW_ERROR_EXCEPTION(ex);
        }
    }

    void DoWrite(const void* buf, size_t len) override
    {
        Check(&IOutputStream::Write, buf, len);
    }

    void DoWriteV(const TPart* parts, size_t count) override
    {
        Check(&IOutputStream::Write, parts, count);
    }

    void DoFlush() override
    {
        Check(&IOutputStream::Flush);
    }

    void DoFinish() override
    {
        Check(&IOutputStream::Finish);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TPositionalFileOutput
    : public IOutputStream
{
public:
    TPositionalFileOutput(TFile file, i64 offset)
        : File_(std::move(file))
        , Offset_(offset)
    { }

    i64 GetPosition() const
    {
        return Offset_;
    }

private:
    const TFile File_;
    i64 Offset_;

    void DoWrite(const void* buf, size_t len) override
    {
        File_.Pwrite(buf, len, Offset_);
        Offset_ += len;
    }
};

////////////////////////////////////////////////////////////////////////////////

// Triggers incremental writeback via sync_file_range every WritebackBatchSize bytes
// so that the final Flush() does not have to flush the whole file at once.
// nullopt writebackBatchSize disables writeback.
class TIncrementalWritebackOutput
    : public IOutputStream
{
public:
    TIncrementalWritebackOutput(
        TFile file,
        i64 startOffset,
        std::optional<i64> writebackBatchSize,
        NLogging::TLogger logger,
        std::unique_ptr<IOutputStream> underlying)
        : Underlying_(std::move(underlying))
        , WritebackBatchSize_(writebackBatchSize)
        , Logger(std::move(logger))
        , File_(std::move(file))
        , FlushedOffset_(startOffset)
    { }

private:
    const std::unique_ptr<IOutputStream> Underlying_;
    const std::optional<i64> WritebackBatchSize_;
    const NLogging::TLogger Logger;

    TFile File_;
    i64 FlushedOffset_;
    i64 UnflushedBytes_ = 0;

    void AccountForWrittenBytes(i64 size)
    {
        if (!WritebackBatchSize_) {
            return;
        }

        UnflushedBytes_ += size;

        if (UnflushedBytes_ >= *WritebackBatchSize_) {
            FlushUnflushedBytes();
        }
    }

    void DoWrite(const void* buf, size_t len) override
    {
        Underlying_->Write(buf, len);
        AccountForWrittenBytes(len);
    }

    void DoWriteV(const TPart* parts, size_t count) override
    {
        i64 totalSize = 0;
        for (size_t index = 0; index < count; ++index) {
            totalSize += parts[index].len;
        }
        Underlying_->Write(parts, count);
        AccountForWrittenBytes(totalSize);
    }

    void DoFlush() override
    {
        Underlying_->Flush();
    }

    void DoFinish() override
    {
        // NB: Finish() is not forwarded to the underlying stream: neither TPositionalFileOutput
        // nor TUnbufferedFileOutput needs it for correctness, and TUnbufferedFileOutput::DoFinish()
        // would fsync the file before the final Flush() in ProduceArtifactFile,
        // defeating the purpose of this class.
        FlushUnflushedBytes();
    }

    void FlushUnflushedBytes()
    {
        if (UnflushedBytes_ == 0) {
            return;
        }

        // NB: Errors are logged and swallowed: sync_file_range fails on some file systems
        // (e.g. tmpfs), the final Flush() guarantees durability anyway, and an exception
        // would disable the location.
        try {
            File_.FlushCache(FlushedOffset_, UnflushedBytes_, /*wait*/ false);
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Incremental writeback failed")
                .With("FileName", File_.GetName())
                .With("Offset", FlushedOffset_)
                .With("Bytes", UnflushedBytes_)
                .With(ex);
        }
        FlushedOffset_ += UnflushedBytes_;
        UnflushedBytes_ = 0;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TErrorInterceptingChunkWriter
    : public IChunkWriter
{
public:
    TErrorInterceptingChunkWriter(TCacheLocationPtr location, TIntrusivePtr<TChunkFileWriter> underlying)
        : Location_(std::move(location))
        , Underlying_(std::move(underlying))
    { }

    TFuture<void> Open() override
    {
        return Check(Underlying_->Open());
    }

    TFuture<void> Cancel() override
    {
        return Underlying_->Cancel();
    }

    bool WriteBlock(
        const IChunkWriter::TWriteBlocksOptions& options,
        const TWorkloadDescriptor& workloadDescriptor,
        const TBlock& block) override
    {
        return Underlying_->WriteBlock(options, workloadDescriptor, block, {});
    }

    bool WriteBlocks(
        const IChunkWriter::TWriteBlocksOptions& options,
        const TWorkloadDescriptor& workloadDescriptor,
        const std::vector<TBlock>& blocks) override
    {
        return Underlying_->WriteBlocks(options, workloadDescriptor, blocks, {});
    }

    TFuture<void> GetReadyEvent() override
    {
        return Check(Underlying_->GetReadyEvent());
    }

    TFuture<void> Close(
        const IChunkWriter::TWriteBlocksOptions& options,
        const TWorkloadDescriptor& workloadDescriptor,
        const NChunkClient::TDeferredChunkMetaPtr& chunkMeta) override
    {
        return Check(Underlying_->Close(options, workloadDescriptor, chunkMeta));
    }

    const NChunkClient::NProto::TChunkInfo& GetChunkInfo() const override
    {
        return Underlying_->GetChunkInfo();
    }

    TWrittenChunkReplicasInfo GetWrittenChunkReplicasInfo() const override
    {
        return Underlying_->GetWrittenChunkReplicasInfo();
    }

    TChunkId GetChunkId() const override
    {
        return Underlying_->GetChunkId();
    }

    NErasure::ECodec GetErasureCodecId() const override
    {
        return Underlying_->GetErasureCodecId();
    }

    const NChunkClient::NProto::TDataStatistics& GetDataStatistics() const override
    {
        return Underlying_->GetDataStatistics();
    }

    bool IsCloseDemanded() const override
    {
        return Underlying_->IsCloseDemanded();
    }

private:
    const TCacheLocationPtr Location_;
    const TIntrusivePtr<TChunkFileWriter> Underlying_;

    TFuture<void> Check(TFuture<void> result)
    {
        return result.Apply(BIND([location = Location_, underlying = Underlying_] (const TError& error) {
            if (error.IsOK()) {
                return OKFuture;
            }
            return underlying->Cancel().Apply(BIND([location, error] (const TError& inner) {
                location->ScheduleDisable(error);
                return inner.IsOK() ? error : error.With(inner);
            }));
        }));
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TArtifactMetaHeader
{
    ui64 Signature = ExpectedSignature;
    ui64 Version = ExpectedVersion;

    static constexpr ui64 ExpectedSignature = 0x313030484d415459ull; // YTAMH001
    static constexpr ui64 ExpectedVersion = 4;
};

struct TArtifactReaderMetaBufferTag { };

////////////////////////////////////////////////////////////////////////////////

class TArtifactCache::TImpl
    : public TAsyncSlruCacheBase<TArtifactKey, TArtifact>
{
public:
    DEFINE_BYREF_RO_PROPERTY(std::vector<TCacheLocationPtr>, Locations);

public:
    TImpl(NDataNode::TDataNodeConfigPtr config, IBootstrap* bootstrap)
        : TAsyncSlruCacheBase(
            TSlruCacheConfig::CreateWithCapacity(config->GetCacheCapacity()),
            ExecNodeProfiler().WithPrefix("/artifact_cache"))
        , Config_(std::move(config))
        , Bootstrap_(bootstrap)
        , Profiler_(ExecNodeProfiler().WithPrefix("/artifact_cache"))
        , ReclamationCounter_(Profiler_.Counter("/reclamation_rate"))
        , ReclamationSkipCounter_(Profiler_.Counter("/reclamation_skip_rate"))
        , DownloadRejectionCounter_(Profiler_.Counter("/download_tracker_rejection_rate"))
        , DownloadRejectionWithReclaimCounter_(Profiler_.Counter(
            "/download_tracker_rejection_rate_reclaim"))
        , ChunkLockFailureCounter_(Profiler_.Counter("/chunk_lock_failure_rate"))
        , ArtifactCacheReaderConfig_(New<NDataNode::TArtifactCacheReaderConfig>())
    { }

    void Initialize()
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        YT_TLOG_INFO("Initializing artifact cache");

        Bootstrap_->GetDynamicConfigManager()->SubscribeBeforeConfigChanged(
            BIND_NO_PROPAGATE(&TArtifactCache::TImpl::OnDynamicConfigChanged, MakeWeak(this)));

        std::vector<TFuture<void>> futures;
        futures.reserve(size(Config_->CacheLocations));
        for (int index = 0; index < std::ssize(Config_->CacheLocations); ++index) {
            auto locationConfig = Config_->CacheLocations[index];

            auto location = New<TCacheLocation>(
                "cache" + ToString(index),
                std::move(locationConfig),
                Bootstrap_,
                // All this stuff is leaky.
                Bootstrap_->GetArtifactCache());

            futures.push_back(
                BIND(&TImpl::InitializeLocation, MakeStrong(this))
                    .AsyncVia(location->GetAuxPoolInvoker())
                    .Run(location));

            Locations_.push_back(std::move(location));
        }

        WaitFor(AllSucceeded(std::move(futures)))
            .ThrowOnError();

        ValidateLocations();

        YT_TLOG_INFO("Artifact cache initialized")
            .With("ArtifactCount", GetSize());

        RunBackgroundValidation();
    }

    bool IsEnabled() const
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        for (const auto& location : Locations_) {
            if (location->IsEnabled()) {
                return true;
            }
        }
        return false;
    }

    std::vector<TArtifactPtr> GetArtifacts()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto chunks = GetAll();
        return std::vector<TArtifactPtr>(
            std::make_move_iterator(chunks.begin()),
            std::make_move_iterator(chunks.end()));
    }

    TFuture<TArtifactPtr> DownloadArtifact(
        const TArtifactKey& key,
        const TArtifactDownloadContext& artifactDownloadContext,
        TNonNullPtr<TCacheEventState> cacheEventState)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto traceContext = CreateTraceContextFromCurrent("ArtifactCache");
        TTraceContextGuard guard(traceContext);
        auto baggage = traceContext->UnpackOrCreateBaggage();
        AddTagToBaggage(baggage, EAggregateIOTag::JobIoKind, "artifact_download");
        AddTagsFromDataSource(baggage, FromProto<NChunkClient::TDataSourcePtr>(key.data_source()));
        traceContext->PackBaggage(std::move(baggage));

        auto chunkReadOptions = MakeClientChunkReadOptions(
            artifactDownloadContext,
            /*bypassArtifactCache*/ false);

        auto Logger = ExecNodeLogger()
            .WithTag("ReadSessionId", chunkReadOptions.ReadSessionId);

        // NB: Artifact key is being formatted as prototext and is pretty verbose.
        // We avoid annotating each relevant line with the full key and log the key
        // only once. Other lines are tagged read session id, which seems sufficient.
        YT_TLOG_INFO("Downloading artifact")
            .With("ArtifactKey", key);

        auto cookie = BeginInsert(key, key.GetFileSizeEstimateOrCrash());
        auto cookieValue = cookie.GetValue();

        if (cookie.IsActive()) {
            auto future = ExtractRegisteredChunk(key);
            // This is a preliminary value: it is downgraded to Miss in DoValidateChunk
            // and below if validation falls back to a network download.
            cacheEventState->CacheEventType = future.IsSet() && !future.GetOrCrash().ValueOrDefault(std::nullopt).has_value()
                ? ECacheEventType::Miss
                : ECacheEventType::Hit;
            return future.Apply(BIND([=, this, this_ = MakeStrong(this), cookie = std::move(cookie), cacheEventState = std::move(cacheEventState)] (const TErrorOr<std::optional<TRegisteredChunkDescriptor>>& optionalDescriptor) mutable {
                if (optionalDescriptor.IsOK() && optionalDescriptor.ValueOrCrash().has_value()) {
                    // Artifact is on disk but not in the in-memory SLRU index (e.g. after node restart).
                    DoValidateArtifact(std::move(cookie), key, artifactDownloadContext, chunkReadOptions, *optionalDescriptor.ValueOrCrash(), Logger, cacheEventState);
                } else {
                    if (!optionalDescriptor.IsOK()) {
                        YT_TLOG_WARNING("Error extracting registered chunk")
                            .With(optionalDescriptor);
                    }

                    cacheEventState->CacheEventType = ECacheEventType::Miss;
                    DoDownloadArtifact(std::move(cookie), key, artifactDownloadContext, chunkReadOptions, Logger);
                }
                return cookieValue.As<TArtifactPtr>();
            }));
        } else {
            YT_TLOG_INFO("Artifact is either found in cache or is being downloaded");
            cacheEventState->CacheEventType = cookieValue.IsSet() && cookieValue.GetOrCrash().IsOK()
                ? ECacheEventType::Hit
                : ECacheEventType::AsyncHit;
        }
        return cookieValue.As<TArtifactPtr>();
    }

    std::function<void(IOutputStream*)> MakeArtifactDownloadProducer(
        const TArtifactKey& key,
        const TArtifactDownloadContext& artifactDownloadContext)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto chunkReadOptions = MakeClientChunkReadOptions(
            artifactDownloadContext,
            /*bypassArtifactCache*/ true);

        decltype(&TImpl::MakeTableProducer) producerBuilder;
        switch (FromProto<EDataSourceType>(key.data_source().type())) {
            case EDataSourceType::File:
                producerBuilder = &TImpl::MakeFileProducer;
                break;
            case EDataSourceType::UnversionedTable:
            case EDataSourceType::VersionedTable:
                producerBuilder = &TImpl::MakeTableProducer;
                break;
            default:
                YT_ABORT();
        }

        return (this->*producerBuilder)(
            key,
            artifactDownloadContext.TrafficMeter,
            chunkReadOptions,
            // TODO(babenko): throttle preparation
            GetUnlimitedThrottler());
    }

    TFuture<void> RemoveChunksByLocation(const TCacheLocationPtr& location, bool forbidSlruResurrection)
    {
        return BIND([=, this, this_ = MakeStrong(this)] {
            for (const auto& chunk : GetAll()) {
                if (chunk->GetLocation() == location) {
                    TryRemove(chunk->GetKey(), forbidSlruResurrection);
                }
            }

            std::vector<TFuture<void>> pendingRegistrations;
            {
                auto guard = Guard(UnvalidatedChunkMapsLock_);
                THashMap<TChunkId, TPendingChunkRegistrationDescriptor> newPendingChunkRegistrationMap;

                for (const auto& [chunkId, chunkDescriptor] : PendingChunkRegistrationMap_) {
                    if (chunkDescriptor.Location == location) {
                        if (!chunkDescriptor.Registration) {
                            continue;
                        }
                        pendingRegistrations.push_back(chunkDescriptor.Registration);
                    }
                    newPendingChunkRegistrationMap.emplace(chunkId, chunkDescriptor);
                }
                PendingChunkRegistrationMap_ = std::move(newPendingChunkRegistrationMap);
            }

            WaitUntilSet(
                AllSet(std::move(pendingRegistrations))
                    .AsVoid());

            {
                auto guard = Guard(UnvalidatedChunkMapsLock_);
                for (const auto& [chunkId, chunkDescriptor] : PendingChunkRegistrationMap_) {
                    YT_VERIFY(chunkDescriptor.Location != location);
                }
                THashMap<TArtifactKey, TRegisteredChunkDescriptor> newRegisteredChunkMap;
                for (const auto& [artifactKey, chunkDescriptor] : RegisteredChunkMap_) {
                    if (chunkDescriptor.Location != location) {
                        newRegisteredChunkMap.emplace(artifactKey, chunkDescriptor);
                    }
                }

                RegisteredChunkMap_ = std::move(newRegisteredChunkMap);
            }

            WaitFor(location->GetTrackedChunkRemovalBarrierFuture())
                .ThrowOnError();
        })
            .AsyncVia(Bootstrap_->GetControlInvoker())
            .Run();
    }

private:
    const NDataNode::TDataNodeConfigPtr Config_;
    IBootstrap* const Bootstrap_;

    const TProfiler Profiler_;
    const TCounter ReclamationCounter_;
    const TCounter ReclamationSkipCounter_;
    const TCounter DownloadRejectionCounter_;
    const TCounter DownloadRejectionWithReclaimCounter_;
    const TCounter ChunkLockFailureCounter_;

    TAtomicIntrusivePtr<NDataNode::TArtifactCacheReaderConfig> ArtifactCacheReaderConfig_;
    NDataNode::TCacheLocationDynamicConfigPtr CacheLocationConfig_;

    //! Describes a registered but not yet validated chunk.
    struct TRegisteredChunkDescriptor
    {
        TCacheLocationPtr Location;
        TChunkDescriptor Descriptor;
    };

    struct TPendingChunkRegistrationDescriptor
    {
        TCacheLocationPtr Location;
        TChunkDescriptor Descriptor;
        TFuture<void> Registration;
    };

    YT_DECLARE_SPIN_LOCK(TSpinLock, UnvalidatedChunkMapsLock_);
    THashMap<TArtifactKey, TRegisteredChunkDescriptor> RegisteredChunkMap_;
    THashMap<TChunkId, TPendingChunkRegistrationDescriptor> PendingChunkRegistrationMap_;

    TPerCategoryThrottlerProvider CreateBandwithThrottlerProvider()
    {
        return MakeUniformPerCategoryThrottlerProvider(Bootstrap_->GetThrottler(EExecNodeThrottlerKind::ArtifactCacheIn));
    }

    void ValidateLocations() const
    {
        if (!Locations_.empty()) {
            const auto& mediumName = Locations_.front()->GetMediumName();
            for (const auto& location : Locations_) {
                if (location->GetMediumName() != mediumName) {
                    THROW_ERROR_EXCEPTION(
                        "Locations %v and %v are configured with distinct media (%Qv != %Qv), "
                        "but multiple cache media on one host are not supported yet",
                        Locations_.front()->GetId(),
                        location->GetId(),
                        mediumName,
                        location->GetMediumName());

                }
            }
        }
    }

    void InitializeLocation(const TCacheLocationPtr& location)
    {
        YT_ASSERT_INVOKER_AFFINITY(location->GetAuxPoolInvoker());

        auto descriptors = location->Scan();

        location->InitializeIds();
        location->InitializePendingDownloadsTracker();

        if (location->GetState() == ELocationState::Crashed) {
            return;
        }

        // If a chunk is discovered on disk, it needs to be registered (which involves reading
        // meta from disk to deserialize the artifact key), and then validated, before finally
        // being inserted into SLRU. This either happens when the artifact is first requested
        // or eventually via background validation.
        for (const auto& descriptor : descriptors) {
            if (IsArtifactChunkId(descriptor.Id)) {
                // These are registered and put into RegisteredChunkMap_ straight away, because
                // their chunk id cannot be reconstructed from an artifact key and therefore we
                // need to deserialize it now.
                RegisterChunk(location, descriptor);
                continue;
            }

            // For single-chunk file artifacts, whose chunk id equals file chunk id, we can
            // postpone registration because their chunk id can be used for lookup instead of
            // artifact key. Before they make it into RegisteredChunkMap_, they will hang around
            // in PendingChunkRegistrationMap_.
            auto guard = Guard(UnvalidatedChunkMapsLock_);
            if (PendingChunkRegistrationMap_.contains(descriptor.Id)) {
                guard.Release();
                RemoveUnregisteredChunkFiles(location, descriptor.Id);
                continue;
            }
            EmplaceOrCrash(PendingChunkRegistrationMap_, descriptor.Id, TPendingChunkRegistrationDescriptor{
                .Location = location,
                .Descriptor = descriptor,
            });
        }

        location->Start();
    }

    void ReconfigureLocations(const NDataNode::TCacheLocationDynamicConfigPtr& config)
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        CacheLocationConfig_ = config;

        for (const auto& location : Locations_) {
            ReconfigureLocation(location);
        }

        ValidateLocations();
    }

    void ReconfigureLocation(const TCacheLocationPtr& location)
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        auto cacheLocation = DynamicPointerCast<TCacheLocation>(location);
        if (!cacheLocation) {
            return;
        }

        if (!CacheLocationConfig_) {
            return;
        }

        const auto& staticLocationConfig = cacheLocation->GetStaticConfig();
        auto locationConfig = staticLocationConfig->ApplyDynamic(CacheLocationConfig_);
        cacheLocation->Reconfigure(locationConfig);
    }

    void RunBackgroundValidation()
    {
        Bootstrap_->GetStorageHeavyInvoker()->Invoke(BIND([this_ = MakeStrong(this), this] {
            // Delay start of background validation to populate chunk cache with useful artifacts.
            TDelayedExecutor::WaitForDuration(Config_->BackgroundArtifactValidationDelay);

            YT_TLOG_INFO("Background artifacts validation started");

            while (true) {
                auto guard = Guard(UnvalidatedChunkMapsLock_);

                if (!RegisteredChunkMap_.empty()) {
                    auto artifactKey = RegisteredChunkMap_.begin()->first;

                    guard.Release();

                    auto cacheEventState = New<TCacheEventState>();
                    auto errorOrChunk = WaitFor(DownloadArtifact(artifactKey, /*artifactDownloadContext*/ {}, cacheEventState));
                    if (!errorOrChunk.IsOK()) {
                        YT_TLOG_WARNING("Background artifact validation failed")
                            .With("ArtifactKey", artifactKey)
                            .With(errorOrChunk);
                    }
                } else if (!PendingChunkRegistrationMap_.empty()) {
                    auto chunkId = PendingChunkRegistrationMap_.begin()->first;
                    GuardedRegisterChunkIfNeeded(chunkId, guard);
                    auto future = PendingChunkRegistrationMap_.begin()->second.Registration;
                    YT_VERIFY(future);

                    guard.Release();

                    auto registrationResult = WaitFor(future);
                    if (!registrationResult.IsOK()) {
                        YT_TLOG_WARNING("Artifact registration failed")
                            .With("ChunkId", chunkId)
                            .With(registrationResult);
                    }
                } else {
                    YT_TLOG_INFO("Background artifacts validation finished");
                    return;
                }

                TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(10));
            }}));
    }

    TFuture<std::optional<TRegisteredChunkDescriptor>> ExtractRegisteredChunk(const TArtifactKey& key)
    {
        auto guard = Guard(UnvalidatedChunkMapsLock_);
        TChunkId chunkId;
        if (key.chunk_specs_size() == 1) {
            chunkId = FromProto<TChunkId>(key.chunk_specs()[0].chunk_id());
            GuardedRegisterChunkIfNeeded(chunkId, guard);
        }
        if (chunkId && PendingChunkRegistrationMap_.contains(chunkId)) {
            const auto& registration = GetOrCrash(PendingChunkRegistrationMap_, chunkId).Registration;
            YT_VERIFY(registration);
            return registration.Apply(BIND([=, this, this_ = MakeStrong(this)] () -> std::optional<TRegisteredChunkDescriptor> {
                auto guard = Guard(UnvalidatedChunkMapsLock_);
                auto it = RegisteredChunkMap_.find(key);
                if (it == RegisteredChunkMap_.end()) {
                    return std::nullopt;
                }
                auto descriptor = std::move(it->second);
                RegisteredChunkMap_.erase(it);
                return std::move(descriptor);
            }));
        }
        if (auto it = RegisteredChunkMap_.find(key); it != RegisteredChunkMap_.end()) {
            auto descriptor = std::move(it->second);
            RegisteredChunkMap_.erase(it);
            return MakeFuture(std::optional(std::move(descriptor)));
        }
        return MakeFuture<std::optional<TRegisteredChunkDescriptor>>(std::nullopt);
    }

    void DoDownloadArtifact(
        TInsertCookie cookie,
        const TArtifactKey& key,
        const TArtifactDownloadContext& artifactDownloadContext,
        const TClientChunkReadOptions& chunkReadOptions,
        NLogging::TLogger Logger)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto cookieValue = cookie.GetValue();
        auto canPrepareSingleChunk = CanPrepareSingleChunk(key);
        auto chunkId = GetOrCreateArtifactId(key, canPrepareSingleChunk);
        Logger.AddTag("ChunkId", chunkId);

        // COMPAT(dann239): Can be replaced with GetFileSizeEstimateOrCrash after 26.2.
        auto dataSize = key.TryGetFileSizeEstimate().value_or(0) + GetChunkMetaFileSizeEstimate(key);

        AcquireNewChunkLocation(chunkId, dataSize)
            .AsUnique()
            .Subscribe(BIND([=, this_ = MakeStrong(this), cookie = std::move(cookie)] (TErrorOr<TCacheLocationWithGuards>&& resultOrError) mutable {
                if (!resultOrError.IsOK()) {
                    constexpr std::string_view message = "Failed to acquire location for artifact chunk";
                    cookie.Cancel(TError(message)
                        .With(resultOrError));
                    YT_TLOG_ERROR(message)
                        .With(resultOrError);
                    return;
                }
                auto result = std::move(resultOrError).ValueOrCrash();

                if (!result.Location) {
                    constexpr std::string_view message = "Cannot find a suitable location for artifact chunk";
                    cookie.Cancel(TError(message));
                    YT_TLOG_ERROR(message);
                    return;
                }

                Logger.AddTag("LocationId", result.Location->GetId());

                YT_TLOG_INFO("Loading artifact into cache");

                decltype(&TImpl::DownloadChunk) downloader;
                if (canPrepareSingleChunk) {
                    downloader = &TImpl::DownloadChunk;
                } else {
                    switch (FromProto<EDataSourceType>(key.data_source().type())) {
                        case EDataSourceType::File:
                            downloader = &TImpl::DownloadFile;
                            break;
                        case EDataSourceType::UnversionedTable:
                        case EDataSourceType::VersionedTable:
                            downloader = &TImpl::DownloadTable;
                            break;
                        default:
                            YT_ABORT();
                    }
                }

                TSessionCounterGuard sessionCounterGuard(result.Location);

                result.Location->GetAuxPoolInvoker()->Invoke(BIND(
                    downloader,
                    this_,
                    key,
                    result.Location,
                    chunkId,
                    Passed(std::move(sessionCounterGuard)),
                    Passed(std::move(result.LockedChunkGuard)),
                    Passed(std::move(result.PendingModification)),
                    artifactDownloadContext,
                    chunkReadOptions,
                    Passed(std::move(cookie)),
                    Logger));
            }));
    }

    void DoValidateArtifact(
        TInsertCookie cookie,
        const TArtifactKey& key,
        const TArtifactDownloadContext& artifactDownloadContext,
        const TClientChunkReadOptions& chunkReadOptions,
        const TRegisteredChunkDescriptor& descriptor,
        NLogging::TLogger Logger,
        TNonNullPtr<TCacheEventState> cacheEventState)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto chunkId = descriptor.Descriptor.Id;
        const auto& location = descriptor.Location;

        Logger
            .AddTag("ChunkId", chunkId)
            .AddTag("LocationId", location->GetId());

        if (!CanPrepareSingleChunk(key)) {
            YT_TLOG_INFO("Skipping validation for multi-chunk artifact");
            auto artifact = CreateArtifact(location, key, descriptor.Descriptor);
            EndInsertIfEnabled(cookie, std::move(artifact), location);
            return;
        }

        YT_TLOG_INFO("Scheduling cached chunk validation");
        location->GetAuxPoolInvoker()->Invoke(BIND(
            &TImpl::DoValidateChunk,
            MakeStrong(this),
            Passed(std::move(cookie)),
            key,
            artifactDownloadContext,
            chunkReadOptions,
            descriptor,
            Logger,
            cacheEventState));
    }

    void DoValidateChunk(
        TInsertCookie cookie,
        const TArtifactKey& key,
        const TArtifactDownloadContext& artifactDownloadContext,
        const TClientChunkReadOptions& chunkReadOptions,
        const TRegisteredChunkDescriptor& descriptor,
        const NLogging::TLogger& Logger,
        TNonNullPtr<TCacheEventState> cacheEventState)
    {
        // NB(psushin): cached chunks (non-artifacts) are not fsynced when written. This may result in truncated or even empty
        // files on power loss. To detect corrupted chunks we validate their size against value in misc extension.
        auto chunkId = descriptor.Descriptor.Id;
        const auto& location = descriptor.Location;

        YT_ASSERT_INVOKER_AFFINITY(location->GetAuxPoolInvoker());

        try {
            YT_TLOG_INFO("Chunk validation started");

            auto dataFileName = location->GetChunkPath(chunkId);

            YT_VERIFY(key.chunk_specs_size() == 1);
            auto miscExt = GetProtoExtension<TMiscExt>(key.chunk_specs()[0].chunk_meta().extensions());

            try {
                TFile dataFile(dataFileName, OpenExisting | RdOnly | CloseOnExec);
                if (dataFile.GetLength() != miscExt.compressed_data_size()) {
                    THROW_ERROR_EXCEPTION("Chunk length mismatch")
                        .With("chunk_id", chunkId)
                        .With("expected_size", miscExt.compressed_data_size())
                        .With("actual_size", dataFile.GetLength());
                }
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Failed to validate cached chunk size")
                    .With(ex);
            }

            YT_TLOG_INFO("Chunk validation completed");

            auto chunk = CreateArtifact(location, key, descriptor.Descriptor);
            EndInsertIfEnabled(cookie, std::move(chunk), location);
        } catch (const std::exception& ex) {
            YT_TLOG_INFO("Chunk is corrupted")
                .With(ex);

            location->RemoveChunkFiles(chunkId, true);

            cacheEventState->CacheEventType = ECacheEventType::Miss;

            DoDownloadArtifact(
                std::move(cookie),
                key,
                artifactDownloadContext,
                chunkReadOptions,
                Logger);
        }
    }

    void OnArtifactCreated(
        const TCacheLocationPtr& location,
        const TChunkDescriptor& descriptor)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        YT_TLOG_DEBUG("Cached chunk object created")
            .With("ChunkId", descriptor.Id)
            .With("LocationId", location->GetId());

        location->UpdateChunkCount(+1);
        location->UpdateUsedSpace(+descriptor.DiskSpace);
    }

    void OnArtifactDestroyed(
        const TCacheLocationPtr& location,
        const TChunkDescriptor& descriptor)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        YT_TLOG_DEBUG("Cached chunk object destroyed")
            .With("ChunkId", descriptor.Id)
            .With("LocationId", location->GetId());

        auto cookie = location->PrepareTrackedChunkRemoval();

        if (auto tracker = location->GetPendingDownloadsTracker()) {
            location->GetAuxPoolInvoker()->Invoke(BIND([tracker, location, descriptor, cookie = std::move(cookie)] () mutable {
                auto modification = WaitFor(
                    tracker->BeginFree(descriptor.DiskSpace)
                        .AsUnique());

                location->UpdateChunkCount(-1);
                location->UpdateUsedSpace(-descriptor.DiskSpace);
                location->RemoveChunkFilesTracked(cookie, descriptor.Id, /*force*/ true);

                if (!modification.IsOK()) {
                    location->ScheduleDisable(modification);
                    return;
                }
                std::move(modification).ValueOrCrash().Finish();
            }));
            return;
        }

        location->UpdateChunkCount(-1);
        location->UpdateUsedSpace(-descriptor.DiskSpace);
        location->GetAuxPoolInvoker()->Invoke(BIND(
            &TCacheLocation::RemoveChunkFilesTracked,
            location,
            Passed(std::move(cookie)),
            descriptor.Id,
            true));
    }

    TArtifactPtr CreateArtifact(
        const TCacheLocationPtr& location,
        const TArtifactKey& key,
        const TChunkDescriptor& descriptor,
        NChunkClient::TRefCountedChunkMetaPtr meta = nullptr,
        TLockedChunkGuard&& lockedChunkGuard = {},
        std::optional<TPendingDownloadsTracker::TPendingModification> pendingModification = {})
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto artifact = New<TArtifact>(
            location,
            descriptor,
            key,
            std::move(meta),
            /*destroyedHandler*/ BIND_NO_PROPAGATE(&TImpl::OnArtifactDestroyed, MakeStrong(this), location, descriptor));
        OnArtifactCreated(location, descriptor);
        std::move(lockedChunkGuard).Release();
        if (pendingModification.has_value()) {
            std::move(*pendingModification).Finish(descriptor.DiskSpace);
        }
        return artifact;
    }

    void EndInsertIfEnabled(
        TInsertCookie& cookie,
        TArtifactPtr artifact,
        const TCacheLocationPtr& location)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (!location->IsEnabled()) {
            cookie.Cancel(
                TError(
                    NExecNode::EErrorCode::ArtifactFetchFailed,
                    "Refusing to insert artifact into a disabled cache location")
                    .With("location_id", location->GetId()));
            return;
        }

        auto key = cookie.GetKey();
        cookie.EndInsert(std::move(artifact));

        if (!location->IsEnabled()) {
            TryRemove(key, /*forbidResurrection*/ true);
        }
    }

    void GuardedRegisterChunkIfNeeded(TChunkId chunkId, const TGuard<TSpinLock>& /*guard*/)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto it = PendingChunkRegistrationMap_.find(chunkId);
        if (it == PendingChunkRegistrationMap_.end()) {
            return;
        }
        if (it->second.Registration) {
            return;
        }

        it->second.Registration = BIND(
            &TImpl::RegisterChunk,
            MakeStrong(this),
            it->second.Location,
            it->second.Descriptor)
            .AsyncVia(it->second.Location->GetAuxPoolInvoker())
            .Run()
            .Apply(BIND([this, this_ = MakeStrong(this), chunkId] (const TError& result) {
                auto guard = Guard(UnvalidatedChunkMapsLock_);
                EraseOrCrash(PendingChunkRegistrationMap_, chunkId);
                result.ThrowOnError();
            })
                .AsyncVia(it->second.Location->GetAuxPoolInvoker()))
            .ToUncancelable();
    }

    void RegisterChunkIfNeeded(TChunkId chunkId)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        GuardedRegisterChunkIfNeeded(chunkId, Guard(UnvalidatedChunkMapsLock_));
    }

    void RegisterChunk(
        const TCacheLocationPtr& location,
        const TChunkDescriptor& descriptor)
    {
        YT_ASSERT_INVOKER_AFFINITY(location->GetAuxPoolInvoker());

        auto chunkId = descriptor.Id;

        auto lockedChunkGuard = location->TryLockChunk(chunkId);
        YT_VERIFY(lockedChunkGuard);

        auto fileRemover = Finally([&] {
            location->RemoveChunkFiles(chunkId, /*force*/ true);
        });

        // RemoveChunkFiles will unlock the chunk instead.
        std::move(lockedChunkGuard).Release();

        auto optionalKey = TryParseArtifactMeta(location, chunkId);
        if (!optionalKey) {
            return;
        }
        const auto& key = *optionalKey;

        // COMPAT(dann239): Previous node versions sometimes constructed "hollow" artifact keys.
        if (!key.IsInitialized()) {
            YT_TLOG_WARNING("Skipping chunk with an uninitialized key")
                .With("ChunkId", chunkId);
            return;
        }

        bool inserted;
        {
            auto guard = Guard(UnvalidatedChunkMapsLock_);
            inserted = RegisteredChunkMap_.emplace(key, TRegisteredChunkDescriptor{
                .Location = location,
                .Descriptor = descriptor
            }).second;
        }

        if (!inserted) {
            YT_TLOG_WARNING("Removing duplicate cached chunk")
                .With("ChunkId", chunkId);
            return;
        }

        fileRemover.Release();
        YT_TLOG_DEBUG("Cached chunk registered")
            .With("ChunkId", chunkId)
            .With("LocationId", location->GetId())
            .With("DiskSpace", descriptor.DiskSpace);
    }


    i64 GetWeight(const TArtifactPtr& artifact) const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return artifact->GetDiskSpace();
    }

    void OnAdded(const TArtifactPtr& artifact) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        YT_TLOG_DEBUG("Chunk object added to cache")
            .With("ChunkId", artifact->GetId())
            .With("LocationId", artifact->GetLocation()->GetId());

        TAsyncSlruCacheBase::OnAdded(artifact);
    }

    void OnRemoved(const TArtifactPtr& artifact) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        YT_TLOG_DEBUG("Chunk object removed from cache")
            .With("ChunkId", artifact->GetId())
            .With("LocationId", artifact->GetLocation()->GetId());

        TAsyncSlruCacheBase::OnRemoved(artifact);
    }

    struct TCacheLocationWithGuards
    {
        TCacheLocationPtr Location;
        TLockedChunkGuard LockedChunkGuard;
        std::optional<TPendingDownloadsTracker::TPendingModification> PendingModification;
    };

    TFuture<TCacheLocationWithGuards> AcquireNewChunkLocation(TChunkId chunkId, i64 dataSize)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        struct TCandidate
        {
            TCacheLocationPtr Location;
            int SessionCount;
            i64 AvailableSpace;
            TPendingDownloadsTrackerPtr Tracker;
        };
        std::vector<TCandidate> candidates;
        for (const auto& location : Locations_) {
            if (location->IsEnabled()) {
                auto tracker = location->GetPendingDownloadsTracker();
                candidates.push_back(TCandidate{
                    .Location = location,
                    .SessionCount = location->GetSessionCount(),
                    .AvailableSpace = tracker ? tracker->GetStats().RemainingSpaceEstimateLow : location->GetAvailableSpace(),
                    .Tracker = tracker,
                });
            }
        }

        SortBy(candidates, [] (const TCandidate& candidate) {
            return std::pair(candidate.SessionCount, -candidate.AvailableSpace);
        });

        bool trackerPresent = std::ranges::any_of(candidates, [] (auto&& candidate) { return candidate.Tracker != nullptr; });
        if (trackerPresent) {
            return BIND([this, this_ = MakeStrong(this), candidates = std::move(candidates), chunkId, dataSize] () -> TCacheLocationWithGuards {
                auto attempt = [&] (bool reclaim) -> TCacheLocationWithGuards {
                    const auto& downloadRejectionCounter = reclaim
                        ? DownloadRejectionWithReclaimCounter_
                        : DownloadRejectionCounter_;

                    for (const auto& candidate : candidates) {
                        const auto& location = candidate.Location;
                        if (!location->IsEnabled()) {
                            continue;
                        }

                        std::optional<TPendingDownloadsTracker::TPendingModification> modification;
                        if (auto tracker = candidate.Tracker) {
                            if (reclaim) {
                                auto usedSpace = location->GetUsedSpace();
                                auto remainingSpace = tracker->GetStats().RemainingSpaceEstimateHigh;
                                if (usedSpace + remainingSpace < dataSize) {
                                    // NB: It is possible for us to underestimate reclaimable space if we raced with
                                    // an artifact creation/deletion.
                                    YT_TLOG_INFO("Skipping reclamation; estimated reclaimable space is insufficient")
                                        .With("ChunkId", chunkId)
                                        .With("LocationId", location->GetId())
                                        .With("UsedSpace", usedSpace)
                                        .With("RemainingSpace", remainingSpace)
                                        .With("DataSize", dataSize);
                                    ReclamationSkipCounter_.Increment();
                                    continue;
                                }

                                YT_TLOG_INFO("Reclaiming location disk space")
                                    .With("ChunkId", chunkId)
                                    .With("LocationId", location->GetId())
                                    .With("UsedSpace", usedSpace)
                                    .With("RemainingSpace", remainingSpace)
                                    .With("DataSize", dataSize);

                                // TODO(dann239): Cancel all pending downloads as well.
                                for (const auto& chunk : GetAll()) {
                                    if (chunk->GetLocation() == location) {
                                        TryRemove(chunk->GetKey(), /*forbidResurrection*/ false);
                                    }
                                }

                                WaitFor(location->GetTrackedChunkRemovalBarrierFuture())
                                    .ThrowOnError();
                            }

                            auto result = WaitFor(
                                tracker->TryBeginDownload(dataSize)
                                    .AsUnique());
                            if (!result.IsOK()) {
                                location->ScheduleDisable(result);
                                continue;
                            }
                            if (result.ValueOrCrash()) {
                                modification.emplace(std::move(*result.ValueOrCrash()));
                            } else {
                                downloadRejectionCounter.Increment();
                                continue;
                            }
                        }
                        // NB: The chunk may fail to lock if its older twin is currently being deleted from the location.
                        if (auto guard = location->TryLockChunk(chunkId)) {
                            return {
                                .Location = location,
                                .LockedChunkGuard = std::move(guard),
                                .PendingModification = std::move(modification),
                            };
                        }
                        ChunkLockFailureCounter_.Increment();
                    }
                    return {};
                };

                if (auto result = attempt(/*reclaim*/ false); result.Location) {
                    return result;
                }

                YT_TLOG_INFO("Failed to acquire chunk location; will try again after reclaiming space")
                    .With("ChunkId", chunkId);
                ReclamationCounter_.Increment();

                return attempt(/*reclaim*/ true);
            })
                .AsyncVia(Bootstrap_->GetJobInvoker())
                .Run();
        }

        for (const auto& candidate : candidates) {
            const auto& location = candidate.Location;
            if (auto guard = location->TryLockChunk(chunkId)) {
                return MakeFuture(TCacheLocationWithGuards{
                    .Location = location,
                    .LockedChunkGuard = std::move(guard),
                });
            }
            ChunkLockFailureCounter_.Increment();
        }

        return MakeFuture(TCacheLocationWithGuards{});
    }

    static TChunkId GetOrCreateArtifactId(const TArtifactKey& key, bool canPrepareSingleChunk)
    {
        if (canPrepareSingleChunk) {
            YT_VERIFY(key.chunk_specs_size() == 1);
            const auto& chunkSpec = key.chunk_specs(0);
            return FromProto<TChunkId>(chunkSpec.chunk_id());
        } else {
            return TChunkId(
                static_cast<ui32>(TInstant::Now().MicroSeconds()),
                static_cast<ui32>(EObjectType::Artifact),
                RandomNumber<ui32>(),
                RandomNumber<ui32>());
        }
    }

    static bool CanPrepareSingleChunk(const TArtifactKey& key)
    {
        if (FromProto<EDataSourceType>(key.data_source().type()) != EDataSourceType::File) {
            return false;
        }
        if (key.chunk_specs_size() != 1) {
            return false;
        }
        if (!key.format().empty()) {
            return false;
        }

        const auto& chunk = key.chunk_specs(0);
        if (chunk.has_lower_limit() && !IsTrivial(chunk.lower_limit())) {
            return false;
        }
        if (chunk.has_upper_limit() && !IsTrivial(chunk.upper_limit())) {
            return false;
        }

        auto miscExt = GetProtoExtension<TMiscExt>(chunk.chunk_meta().extensions());
        auto compressionCodecId = TryCheckedEnumCast<NCompression::ECodec>(miscExt.compression_codec());
        if (compressionCodecId != NCompression::ECodec::None) {
            return false;
        }

        auto chunkId = FromProto<TChunkId>(chunk.chunk_id());
        if (IsErasureChunkId(chunkId)) {
            return false;
        }

        return true;
    }

    struct TFileChunkLayout
    {
        std::vector<i64> Offsets;
        std::vector<i64> Sizes;
        i64 TotalSize = 0;
    };

    static std::optional<TFileChunkLayout> TryGetFileChunkLayout(const TArtifactKey& key)
    {
        std::vector<i64> offsets;
        std::vector<i64> sizes;
        i64 offset = 0;
        const auto& chunkSpecs = key.chunk_specs();
        for (const auto& chunkSpec : chunkSpecs) {
            if (chunkSpec.has_lower_limit() && !IsTrivial(chunkSpec.lower_limit())) {
                return std::nullopt;
            }
            if (chunkSpec.has_upper_limit() && !IsTrivial(chunkSpec.upper_limit())) {
                return std::nullopt;
            }
            if (!chunkSpec.has_uncompressed_data_size_override()) {
                return std::nullopt;
            }
            const auto chunkSize = chunkSpec.uncompressed_data_size_override();
            if (chunkSize <= 0) {
                return std::nullopt;
            }
            offsets.push_back(offset);
            sizes.push_back(chunkSize);
            offset += chunkSize;
        }
        if (std::ssize(offsets) < 2) {
            return std::nullopt;
        }
        return TFileChunkLayout{
            .Offsets = std::move(offsets),
            .Sizes = std::move(sizes),
            .TotalSize = offset,
        };
    }

    TClientChunkReadOptions MakeClientChunkReadOptions(
        TArtifactDownloadContext artifactDownloadContext,
        bool bypassArtifactCache)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto workloadDescriptor = GetArtifactCacheReaderConfig()->WorkloadDescriptor;
        auto& annotations = workloadDescriptor.Annotations;
        annotations = artifactDownloadContext.WorkloadDescriptorAnnotations;
        annotations.push_back("Type: ArtifactCache");
        annotations.push_back(Format("BypassArtifactCache: %v", bypassArtifactCache));

        return TClientChunkReadOptions{
            .WorkloadDescriptor = workloadDescriptor,
            .ReadSessionId = TReadSessionId::Create()
        };
    }

    void DownloadChunk(
        const TArtifactKey& key,
        const TCacheLocationPtr& location,
        TChunkId chunkId,
        TSessionCounterGuard /*sessionCounterGuard*/,
        TLockedChunkGuard lockedChunkGuard,
        std::optional<TPendingDownloadsTracker::TPendingModification> pendingModification,
        const TArtifactDownloadContext& artifactDownloadContext,
        const TClientChunkReadOptions& chunkReadOptions,
        TInsertCookie cookie,
        const NLogging::TLogger& Logger)
    {
        YT_ASSERT_INVOKER_AFFINITY(location->GetAuxPoolInvoker());

        const auto& chunkSpec = key.chunk_specs(0);
        auto seedReplicas = GetReplicasFromChunkSpec(chunkSpec);

        try {
            auto remoteReaderOptions = New<TRemoteReaderOptions>();
            remoteReaderOptions->EnableP2P = true;

            auto artifactCacheReaderConfig = GetArtifactCacheReaderConfig();

            auto traceContext = CreateTraceContextFromCurrent("ChunkReader");
            TTraceContextGuard guard(traceContext);

            PackBaggageFromDataSource(traceContext, FromProto<NChunkClient::TDataSourcePtr>(key.data_source()));

            auto chunkReaderHost = New<TChunkReaderHost>(
                Bootstrap_->GetClient(),
                Bootstrap_->GetLocalDescriptor(),
                Bootstrap_->GetBlockCache(),
                /*chunkMetaCache*/ nullptr,
                CreateBandwithThrottlerProvider(),
                Bootstrap_->GetReadRpsOutThrottler(),
                /*mediumThrottler*/ nullptr,
                artifactDownloadContext.TrafficMeter);

            auto chunkReader = CreateReplicationReader(
                artifactCacheReaderConfig,
                remoteReaderOptions,
                std::move(chunkReaderHost),
                chunkId,
                std::move(seedReplicas));

            auto fileName = location->GetChunkPath(chunkId);
            auto checkedChunkWriter = New<TErrorInterceptingChunkWriter>(
                location,
                New<TChunkFileWriter>(
                    location->GetIOEngine(),
                    chunkId,
                    fileName,
                    /*syncOnClose*/ false));

            IChunkWriter::TWriteBlocksOptions writeBlocksOptions;

            YT_TLOG_DEBUG("Opening chunk writer");

            WaitFor(checkedChunkWriter->Open())
                .ThrowOnError();

            YT_TLOG_DEBUG("Getting chunk meta");

            auto chunkMeta = WaitFor(chunkReader->GetMeta(IChunkReader::TGetMetaOptions{
                .ClientOptions = chunkReadOptions,
            }))
                .ValueOrThrow();

            // Download all blocks.
            auto blocksExt = GetProtoExtension<NChunkClient::NProto::TBlocksExt>(chunkMeta->extensions());
            int blockCount = blocksExt.blocks_size();
            std::vector<TBlockFetcher::TBlockInfo> blocks;
            blocks.reserve(blockCount);
            for (int index = 0; index < blockCount; ++index) {
                blocks.push_back({
                    .ReaderIndex = 0,
                    .BlockIndex = index,
                    .Priority = index,
                    .UncompressedDataSize = blocksExt.blocks(index).size(),
                    .BlockType = EBlockType::None,
                });
            }

            auto memoryManagerHolder = TChunkReaderMemoryManager::CreateHolder(
                TChunkReaderMemoryManagerOptions(artifactCacheReaderConfig->WindowSize));

            i64 requiredMemory = 0;
            for (const auto& block : blocks) {
                requiredMemory = std::max(requiredMemory, block.UncompressedDataSize);
            }
            memoryManagerHolder->Get()->SetRequiredMemorySize(requiredMemory);

            auto blockFetcher = New<TBlockFetcher>(
                artifactCacheReaderConfig,
                std::move(blocks),
                std::move(memoryManagerHolder),
                std::vector<IChunkReaderPtr>({chunkReader}),
                GetNullBlockCache(),
                NCompression::ECodec::None,
                /*compressionRatio*/ 1.0,
                chunkReadOptions);
            blockFetcher->Start();

            for (int index = 0; index < blockCount; ++index) {
                YT_TLOG_DEBUG("Downloading block")
                    .With("Block", index);

                auto block = WaitFor(blockFetcher->FetchBlock(index))
                    .ValueOrThrow();

                YT_TLOG_DEBUG("Writing block")
                    .With("Block", index);

                if (!checkedChunkWriter->WriteBlock(writeBlocksOptions, chunkReadOptions.WorkloadDescriptor, block)) {
                    WaitFor(checkedChunkWriter->GetReadyEvent())
                        .ThrowOnError();
                }

                WaitFor(location->GetInThrottler()->Throttle(block.Size()))
                    .ThrowOnError();
            }

            YT_TLOG_DEBUG("Closing chunk");

            auto deferredChunkMeta = New<TDeferredChunkMeta>();
            deferredChunkMeta->CopyFrom(*chunkMeta);

            WaitFor(checkedChunkWriter->Close(
                writeBlocksOptions,
                chunkReadOptions.WorkloadDescriptor,
                deferredChunkMeta))
                .ThrowOnError();

            if (Bootstrap_->GetIOTracker()->IsEnabled()) {
                Bootstrap_->GetIOTracker()->Enqueue(
                    TIOCounters{
                        .Bytes = checkedChunkWriter->GetChunkInfo().disk_space(),
                        .IORequests = 1,
                    },
                    /*tags*/ {
                        {FormatIOTag(ERawIOTag::LocationId), ToString(location->GetId())},
                        {FormatIOTag(EAggregateIOTag::LocationType), FormatEnum(location->GetType())},
                        {FormatIOTag(EAggregateIOTag::Medium), location->GetMediumName()},
                        {FormatIOTag(EAggregateIOTag::DiskFamily), location->GetDiskFamily()},
                        {FormatIOTag(EAggregateIOTag::Direction), "write"},
                        {FormatIOTag(EAggregateIOTag::User), GetCurrentAuthenticationIdentity().User},
                        {FormatIOTag(ERawIOTag::ChunkId), ToString(chunkId)},
                    });
            }

            YT_TLOG_INFO("Chunk is downloaded into cache");

            TChunkDescriptor descriptor(chunkId, checkedChunkWriter->GetChunkInfo().disk_space());
            auto chunk = CreateArtifact(
                location,
                key,
                descriptor,
                std::move(chunkMeta),
                std::move(lockedChunkGuard),
                std::move(pendingModification));

            EndInsertIfEnabled(cookie, std::move(chunk), location);
        } catch (const std::exception& ex) {
            auto error = TError(
                "Error downloading chunk %v into cache",
                chunkId)
                .With(ex);
            cookie.Cancel(error);
            YT_TLOG_WARNING("Error downloading chunk into cache")
                .With("ChunkId", chunkId)
                .With(ex);
        }
    }

    void DownloadFile(
        const TArtifactKey& key,
        const TCacheLocationPtr& location,
        TChunkId chunkId,
        TSessionCounterGuard /*sessionCounterGuard*/,
        TLockedChunkGuard lockedChunkGuard,
        std::optional<TPendingDownloadsTracker::TPendingModification> pendingModification,
        const TArtifactDownloadContext& artifactDownloadContext,
        const TClientChunkReadOptions& chunkReadOptions,
        TInsertCookie cookie,
        const NLogging::TLogger& Logger)
    {
        YT_ASSERT_INVOKER_AFFINITY(location->GetAuxPoolInvoker());

        try {
            auto readerConfig = GetArtifactCacheReaderConfig();

            auto chunkLayout = readerConfig->MaxParallelDownloadChunks > 1
                ? TryGetFileChunkLayout(key)
                : std::nullopt;

            TArtifactPtr artifact;
            if (chunkLayout) {
                YT_TLOG_INFO("Downloading file artifact in parallel")
                    .With("ChunkCount", std::ssize(chunkLayout->Offsets))
                    .With("TotalSize", chunkLayout->TotalSize)
                    .With("MaxParallelDownloadChunks", readerConfig->MaxParallelDownloadChunks);

                artifact = ProduceArtifactFileFromChunks(
                    key,
                    location,
                    chunkId,
                    std::move(lockedChunkGuard),
                    std::move(pendingModification),
                    artifactDownloadContext,
                    chunkReadOptions,
                    *chunkLayout,
                    Logger);
            } else {
                auto producer = MakeFileProducer(
                    key,
                    artifactDownloadContext.TrafficMeter,
                    chunkReadOptions,
                    location->GetInThrottler());

                artifact = ProduceArtifactFile(
                    key,
                    location,
                    chunkId,
                    std::move(lockedChunkGuard),
                    std::move(pendingModification),
                    producer,
                    Logger);
            }

            EndInsertIfEnabled(cookie, std::move(artifact), location);
        } catch (const std::exception& ex) {
            auto error = TError("Error downloading file artifact into cache")
                .With(ex);
            cookie.Cancel(error);
            YT_TLOG_WARNING("Error downloading file artifact into cache")
                .With(ex);
        }
    }

    void DownloadFileChunk(
        const std::shared_ptr<const TArtifactKey>& key,
        const TCacheLocationPtr& location,
        const TChunkSpec& chunkSpec,
        i64 offset,
        TFile dataFile,
        i64 expectedSize,
        const TArtifactDownloadContext& artifactDownloadContext,
        const TClientChunkReadOptions& chunkReadOptions,
        const IMultiReaderMemoryManagerPtr& multiReaderMemoryManager,
        const std::function<void()>& cleanupTempFiles,
        const NLogging::TLogger& Logger)
    {
        auto readerConfig = GetArtifactCacheReaderConfig();

        // Each chunk gets its own child memory manager: the shared manager is finalized
        // once a chunk's only reader is opened, and a subsequent reader registration would fail.
        auto childMemoryManager = multiReaderMemoryManager->CreateMultiReaderMemoryManager(
            readerConfig->WindowSize);

        auto positionalOutput = std::make_unique<TPositionalFileOutput>(dataFile, offset);
        auto* positionalOutputPtr = positionalOutput.get();

        TErrorInterceptingOutput checkedOutput(
            location,
            std::make_unique<TIncrementalWritebackOutput>(
                std::move(dataFile),
                offset,
                readerConfig->WritebackBatchSize,
                Logger,
                std::move(positionalOutput)),
            Bootstrap_->GetDynamicConfig()->ExecNode->ChunkCache->TestCacheLocationDisabling,
            cleanupTempFiles);

        auto producer = MakeFileProducer(
            key,
            artifactDownloadContext.TrafficMeter,
            chunkReadOptions,
            location->GetInThrottler(),
            std::vector<TChunkSpec>{chunkSpec},
            std::move(childMemoryManager));

        producer(&checkedOutput);
        checkedOutput.Finish();

        auto writtenBytes = positionalOutputPtr->GetPosition() - offset;
        if (writtenBytes != expectedSize) {
            THROW_ERROR_EXCEPTION("Chunk %v produced an artifact file chunk of unexpected size",
                FromProto<TChunkId>(chunkSpec.chunk_id()))
                .With("expected_size", expectedSize)
                .With("written_size", writtenBytes)
                .With("offset", offset);
        }
    }

    TArtifactPtr ProduceArtifactFileFromChunks(
        const TArtifactKey& key,
        const TCacheLocationPtr& location,
        TChunkId chunkId,
        TLockedChunkGuard lockedChunkGuard,
        std::optional<TPendingDownloadsTracker::TPendingModification> pendingModification,
        const TArtifactDownloadContext& artifactDownloadContext,
        const TClientChunkReadOptions& chunkReadOptions,
        const TFileChunkLayout& chunkLayout,
        const NLogging::TLogger& Logger)
    {
        YT_ASSERT_INVOKER_AFFINITY(location->GetAuxPoolInvoker());

        auto dataFileFiller = [&] (const TArtifactDataContext& context) {
            auto readerConfig = GetArtifactCacheReaderConfig();

            auto multiReaderMemoryManager = CreateParallelReaderMemoryManager(
                TParallelReaderMemoryManagerOptions{
                    .TotalReservedMemorySize = readerConfig->MaxBufferSize,
                    .MaxInitialReaderReservedMemory = readerConfig->WindowSize,
                },
                NChunkClient::TDispatcher::Get()->GetReaderMemoryManagerInvoker());

            auto sharedKey = std::make_shared<const TArtifactKey>(key);

            const auto& chunkSpecs = key.chunk_specs();

            std::vector<TCallback<TFuture<void>()>> chunkCallbacks;
            chunkCallbacks.reserve(std::ssize(chunkSpecs));
            for (int index = 0; index < std::ssize(chunkSpecs); ++index) {
                chunkCallbacks.push_back(
                    BIND(
                        &TImpl::DownloadFileChunk,
                        MakeStrong(this),
                        sharedKey,
                        location,
                        chunkSpecs[index],
                        chunkLayout.Offsets[index],
                        context.DataFile,
                        chunkLayout.Sizes[index],
                        artifactDownloadContext,
                        chunkReadOptions,
                        multiReaderMemoryManager,
                        context.CleanupTempFiles,
                        Logger)
                        .AsyncVia(location->GetAuxPoolInvoker()));
            }

            WaitFor(RunWithAllSucceededBoundedConcurrency(
                std::move(chunkCallbacks),
                readerConfig->MaxParallelDownloadChunks))
                .ThrowOnError();
        };

        return ProduceArtifactFile(
            key,
            location,
            chunkId,
            std::move(lockedChunkGuard),
            std::move(pendingModification),
            dataFileFiller,
            std::ssize(chunkLayout.Offsets),
            Logger);
    }

    std::function<void(IOutputStream*)> MakeFileProducer(
        const TArtifactKey& key,
        const TTrafficMeterPtr& trafficMeter,
        const TClientChunkReadOptions& chunkReadOptions,
        const IThroughputThrottlerPtr& throttler)
    {
        return MakeFileProducer(
            std::make_shared<const TArtifactKey>(key),
            trafficMeter,
            chunkReadOptions,
            throttler,
            std::vector<TChunkSpec>(key.chunk_specs().begin(), key.chunk_specs().end()),
            /*multiReaderMemoryManager*/ nullptr);
    }

    std::function<void(IOutputStream*)> MakeFileProducer(
        std::shared_ptr<const TArtifactKey> key,
        const TTrafficMeterPtr& trafficMeter,
        const TClientChunkReadOptions& chunkReadOptions,
        const IThroughputThrottlerPtr& throttler,
        const std::vector<TChunkSpec>& chunkSpecs,
        IMultiReaderMemoryManagerPtr multiReaderMemoryManager)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto readerOptions = New<TMultiChunkReaderOptions>();
        readerOptions->EnableP2P = true;

        auto chunkReaderHost = New<TChunkReaderHost>(
            Bootstrap_->GetClient(),
            Bootstrap_->GetLocalDescriptor(),
            Bootstrap_->GetBlockCache(),
            /*chunkMetaCache*/ nullptr,
            CreateBandwithThrottlerProvider(),
            Bootstrap_->GetReadRpsOutThrottler(),
            /*mediumThrottler*/ nullptr,
            trafficMeter);
        auto reader = CreateFileMultiChunkReader(
            GetArtifactCacheReaderConfig(),
            std::move(readerOptions),
            std::move(chunkReaderHost),
            chunkReadOptions,
            chunkSpecs,
            FromProto<NChunkClient::TDataSourcePtr>(key->data_source()),
            std::move(multiReaderMemoryManager));

        auto asyncStream = CreateFileReaderAdapter(reader);
        auto prefetchingStream = CreatePrefetchingAdapter(
            std::move(asyncStream),
            GetArtifactCacheReaderConfig()->WindowSize);

        return [prefetchingStream, key = std::move(key), throttler] (IOutputStream* output) {
            TThrottlingOutput throttlingOutput(output, throttler);
            auto syncStream = CreateSyncAdapter(prefetchingStream);

            const void* buf;
            while (true) {
                size_t size;
                try {
                    size = syncStream->Next(&buf);
                } catch (const std::exception& ex) {
                    THROW_ERROR_EXCEPTION(
                        NExecNode::EErrorCode::ArtifactFetchFailed,
                        "Error while fetching artifact chunks")
                        .With("path", key->data_source().path())
                        .With("filesystem", FromProto<NControllerAgent::ELayerFilesystem>(key->filesystem()))
                        .With(ex);
                }
                if (size == 0) {
                    break;
                }
                throttlingOutput.Write(buf, size);
            }
        };
    }

    void DownloadTable(
        const TArtifactKey& key,
        const TCacheLocationPtr& location,
        TChunkId chunkId,
        TSessionCounterGuard /*sessionCounterGuard*/,
        TLockedChunkGuard lockedChunkGuard,
        std::optional<TPendingDownloadsTracker::TPendingModification> pendingModification,
        const TArtifactDownloadContext& artifactDownloadContext,
        const TClientChunkReadOptions& chunkReadOptions,
        TInsertCookie cookie,
        const NLogging::TLogger& Logger)
    {
        YT_ASSERT_INVOKER_AFFINITY(location->GetAuxPoolInvoker());

        try {
            auto producer = MakeTableProducer(
                key,
                artifactDownloadContext.TrafficMeter,
                chunkReadOptions,
                location->GetInThrottler());

            auto chunk = ProduceArtifactFile(
                key,
                location,
                chunkId,
                std::move(lockedChunkGuard),
                std::move(pendingModification),
                producer,
                Logger);
            EndInsertIfEnabled(cookie, std::move(chunk), location);
        } catch (const std::exception& ex) {
            auto error = TError("Error downloading table artifact into cache")
                .With(ex);
            cookie.Cancel(error);
            YT_TLOG_WARNING("Error downloading table artifact into cache")
                .With("ArtifactKey", key)
                .With("ChunkId", chunkId)
                .With(ex);
        }
    }

    // COMPAT(levysotsky): This function is to be removed after both CA and nodes are updated.
    // See YT-16507.
    static NTableClient::TTableSchemaPtr SetStableNames(
        const NTableClient::TTableSchemaPtr& schema,
        const NTableClient::TColumnRenameDescriptors& renameDescriptors)
    {
        THashMap<std::string, std::string> nameToStableName;
        for (const auto& renameDescriptor : renameDescriptors) {
            nameToStableName.emplace(renameDescriptor.NewName, renameDescriptor.OriginalName);
        }

        std::vector<NTableClient::TColumnSchema> columns;
        for (const auto& originalColumn : schema->Columns()) {
            auto& column = columns.emplace_back(originalColumn);
            YT_VERIFY(!column.IsRenamed());
            if (auto it = nameToStableName.find(column.Name())) {
                column.SetStableName(NTableClient::TColumnStableName(it->second));
            }
        }
        return New<NTableClient::TTableSchema>(
            std::move(columns),
            schema->IsStrict(),
            schema->IsUniqueKeys(),
            schema->GetSchemaModification());
    }

    std::function<void(IOutputStream*)> MakeTableProducer(
        const TArtifactKey& key,
        const TTrafficMeterPtr& trafficMeter,
        const TClientChunkReadOptions& chunkReadOptions,
        const IThroughputThrottlerPtr& throttler)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto nameTable = New<TNameTable>();

        auto readerOptions = New<NTableClient::TTableReaderOptions>();
        readerOptions->EnableP2P = true;

        std::vector<TDataSliceDescriptor> dataSliceDescriptors;
        auto dataSourceDirectory = New<NChunkClient::TDataSourceDirectory>();

        NChunkClient::TDataSourcePtr dataSource;
        FromProto(&dataSource, key.data_source());

        if (dataSource->Schema() && !dataSource->Schema()->HasRenamedColumns()) {
            dataSource->Schema() = SetStableNames(
                dataSource->Schema(),
                dataSource->ColumnRenameDescriptors());
        }

        dataSourceDirectory->DataSources().push_back(dataSource);

        switch (dataSource->GetType()) {
            case EDataSourceType::UnversionedTable:
                for (const auto& chunkSpec : key.chunk_specs()) {
                    dataSliceDescriptors.push_back(TDataSliceDescriptor(chunkSpec));
                }
                break;

            case EDataSourceType::VersionedTable:
                dataSliceDescriptors.push_back(TDataSliceDescriptor(FromProto<std::vector<TChunkSpec>>(key.chunk_specs())));
                break;

            default:
                YT_ABORT();
        }

        auto chunkReaderHost = New<TChunkReaderHost>(
            Bootstrap_->GetClient(),
            Bootstrap_->GetLocalDescriptor(),
            Bootstrap_->GetBlockCache(),
            /*chunkMetaCache*/ nullptr,
            CreateBandwithThrottlerProvider(),
            Bootstrap_->GetReadRpsOutThrottler(),
            /*mediumThrottler*/ nullptr,
            trafficMeter);
        auto reader = CreateSchemalessSequentialMultiReader(
            GetArtifactCacheReaderConfig(),
            std::move(readerOptions),
            New<TMultiChunkReaderHost>(std::move(chunkReaderHost)),
            dataSourceDirectory,
            std::move(dataSliceDescriptors),
            /*hintKeys*/ std::nullopt,
            nameTable,
            chunkReadOptions,
            TReaderInterruptionOptions::InterruptibleWithEmptyKey(),
            /*columnFilter*/ {},
            /*partitionTags*/ {});

        auto schema = dataSource->Schema();
        auto columns = dataSource->Columns();
        auto format = ConvertTo<NFormats::TFormat>(TYsonString(key.format()));

        return [
            reader = std::move(reader),
            schema = std::move(schema),
            columns = std::move(columns),
            format,
            nameTable,
            key,
            throttler
        ] (IOutputStream* output) {
            TThrottlingOutput throttlingOutput(output, throttler);
            auto writer = CreateStaticTableWriterForFormat(
                format,
                nameTable,
                {schema ? schema : New<TTableSchema>()},
                {columns},
                CreateAsyncAdapter(&throttlingOutput),
                false, /*enableContextSaving*/
                New<TControlAttributesConfig>(),
                0);

            PipeReaderToWriterByBatches(
                CreateApiFromSchemalessChunkReaderAdapter(reader),
                writer,
                TPipeReaderToWriterByBatchesOptions{
                    .StartingOptions = {
                        .MaxRowsPerRead = TableArtifactBufferRowCount,
                        .Columnar = (format.GetType() == EFormatType::Arrow),
                    },
                    .ReaderErrorWrapper = [key] (TError readerError) {
                        return TError(
                            NExecNode::EErrorCode::ArtifactFetchFailed,
                            "Error while fetching artifact chunks")
                            .With("path", key.data_source().path())
                            .With("filesystem", FromProto<NControllerAgent::ELayerFilesystem>(key.filesystem()))
                            .With(std::move(readerError));
                    },
                });
        };
    }

    struct TArtifactDataContext
    {
        TFile& DataFile;
        std::function<void()> CleanupTempFiles;
    };

    TArtifactPtr ProduceArtifactFile(
        const TArtifactKey& key,
        const TCacheLocationPtr& location,
        TChunkId chunkId,
        TLockedChunkGuard lockedChunkGuard,
        std::optional<TPendingDownloadsTracker::TPendingModification> pendingModification,
        const std::function<void(IOutputStream*)>& producer,
        const NLogging::TLogger& Logger)
    {
        auto dataFileFiller = [&] (const TArtifactDataContext& context) {
            TErrorInterceptingOutput checkedOutput(
                location,
                std::make_unique<TIncrementalWritebackOutput>(
                    context.DataFile,
                    /*startOffset*/ 0,
                    GetArtifactCacheReaderConfig()->WritebackBatchSize,
                    Logger,
                    std::make_unique<TUnbufferedFileOutput>(context.DataFile)),
                Bootstrap_->GetDynamicConfig()->ExecNode->ChunkCache->TestCacheLocationDisabling,
                context.CleanupTempFiles);

            producer(&checkedOutput);
            checkedOutput.Finish();
        };

        return ProduceArtifactFile(
            key,
            location,
            chunkId,
            std::move(lockedChunkGuard),
            std::move(pendingModification),
            dataFileFiller,
            /*ioRequestCount*/ 1,
            Logger);
    }

    TArtifactPtr ProduceArtifactFile(
        const TArtifactKey& key,
        const TCacheLocationPtr& location,
        TChunkId chunkId,
        TLockedChunkGuard lockedChunkGuard,
        std::optional<TPendingDownloadsTracker::TPendingModification> pendingModification,
        const std::function<void(const TArtifactDataContext&)>& dataFileFiller,
        int ioRequestCount,
        const NLogging::TLogger& Logger)
    {
        YT_ASSERT_INVOKER_AFFINITY(location->GetAuxPoolInvoker());

        YT_TLOG_INFO("Producing artifact file");

        auto dataFileName = location->GetChunkPath(chunkId);
        auto metaFileName = dataFileName + ArtifactMetaSuffix;
        auto tempDataFileName = dataFileName + std::string(NFS::TempFileSuffix);
        auto tempMetaFileName = metaFileName + std::string(NFS::TempFileSuffix);

        auto metaBlob = SerializeProtoToRef(key);
        TArtifactMetaHeader metaHeader;

        std::unique_ptr<TFile> tempDataFile;
        std::unique_ptr<TFile> tempMetaFile;
        i64 chunkSize;

        auto cleanupTempFiles = [=] {
            for (const auto& path : {tempDataFileName, tempMetaFileName}) {
                try {
                    if (NFS::Exists(path)) {
                        NFS::Remove(path);
                    }
                } catch (const std::exception& ex) {
                    YT_TLOG_ERROR("Failed to cleanup a temporary file")
                        .With("Path", path)
                        .With(ex);
                }
            }
        };

        location->DisableOnError(BIND([&] {
            auto guard = Finally(cleanupTempFiles);

            // TODO(babenko): migrate to std::string (TFile is TString-only).
            tempDataFile = std::make_unique<TFile>(
                TString(tempDataFileName),
                CreateAlways | WrOnly | Seq | CloseOnExec);
            tempDataFile->Flock(LOCK_EX);

            // TODO(babenko): migrate to std::string (TFile is TString-only).
            tempMetaFile = std::make_unique<TFile>(
                TString(tempMetaFileName),
                CreateAlways | WrOnly | Seq | CloseOnExec);
            tempMetaFile->Flock(LOCK_EX);

            guard.Release();
        })).Run();

        auto traceContext = CreateTraceContextFromCurrent("ArtifactCache");
        TTraceContextGuard guard(traceContext);

        PackBaggageFromDataSource(traceContext, FromProto<NChunkClient::TDataSourcePtr>(key.data_source()));

        TArtifactDataContext dataFileContext{*tempDataFile, cleanupTempFiles};
        dataFileFiller(dataFileContext);

        if (Bootstrap_->GetIOTracker()->IsEnabled()) {
            Bootstrap_->GetIOTracker()->Enqueue(
                TIOCounters{
                    .Bytes = tempDataFile->GetLength(),
                    .IORequests = ioRequestCount,
                },
                /*tags*/ {
                    {FormatIOTag(ERawIOTag::LocationId), ToString(location->GetId())},
                    {FormatIOTag(EAggregateIOTag::LocationType), FormatEnum(location->GetType())},
                    {FormatIOTag(EAggregateIOTag::Medium), location->GetMediumName()},
                    {FormatIOTag(EAggregateIOTag::DiskFamily), location->GetDiskFamily()},
                    {FormatIOTag(EAggregateIOTag::Direction), "write"},
                    {FormatIOTag(EAggregateIOTag::User), GetCurrentAuthenticationIdentity().User},
                    {FormatIOTag(ERawIOTag::ChunkId), ToString(chunkId)},
                });
        }

        location->DisableOnError(BIND([&] {
            auto guard = Finally(cleanupTempFiles);

            chunkSize = tempDataFile->GetLength();
            tempDataFile->Flush();
            tempDataFile->Close();

            tempMetaFile->Write(static_cast<void*>(&metaHeader), sizeof(TArtifactMetaHeader));
            tempMetaFile->Write(metaBlob.Begin(), metaBlob.Size());
            tempMetaFile->Flush();
            tempMetaFile->Close();

            NFS::Rename(tempMetaFileName, metaFileName);
            NFS::Rename(tempDataFileName, dataFileName);

            guard.Release();
        })).Run();

        TChunkDescriptor descriptor(chunkId);
        descriptor.DiskSpace = chunkSize + GetChunkMetaFileSizeEstimate(key);
        return CreateArtifact(
            location,
            key,
            descriptor,
            /*meta*/ nullptr,
            std::move(lockedChunkGuard),
            std::move(pendingModification));
    }

    std::optional<TArtifactKey> TryParseArtifactMeta(
        const TCacheLocationPtr& location,
        TChunkId chunkId)
    {
        YT_ASSERT_INVOKER_AFFINITY(location->GetAuxPoolInvoker());

        auto dataFileName = location->GetChunkPath(chunkId);

        if (!IsArtifactChunkId(chunkId)) {
            auto chunkReader = New<TChunkFileReader>(
                location->GetIOEngine(),
                chunkId,
                dataFileName);

            auto options = MakeClientChunkReadOptions(
                /*artifactDownloadContext*/ {},
                /*bypassArtifactCache*/ false);

            auto metaOrError = WaitFor(chunkReader->GetMeta(options));
            if (!metaOrError.IsOK()) {
                YT_TLOG_WARNING("Failed to read cached chunk meta")
                    .With(metaOrError);
                return std::nullopt;
            }

            auto meta = std::move(metaOrError.Value());

            auto chunkSpec = TChunkSpec();
            ToProto(chunkSpec.mutable_chunk_id(), chunkId);
            chunkSpec.mutable_chunk_meta()->CopyFrom(*meta);

            return TArtifactKey(EDataSourceType::File, {std::move(chunkSpec)});
        }

        auto metaFileName = dataFileName + ArtifactMetaSuffix;

        TSharedMutableRef metaBlob;

        location->DisableOnError(BIND([&] {
            // TODO(babenko): migrate to std::string (TFile is TString-only).
            TFile metaFile(
                TString(metaFileName),
                OpenExisting | RdOnly | Seq | CloseOnExec);
            TFileInput metaInput(metaFile);
            metaBlob = TSharedMutableRef::Allocate<TArtifactReaderMetaBufferTag>(metaFile.GetLength());
            metaInput.Read(metaBlob.Begin(), metaFile.GetLength());
        })).Run();

        if (metaBlob.Size() < sizeof(TArtifactMetaHeader)) {
            YT_TLOG_WARNING("Artifact meta file is too short")
                .With("FileName", metaFileName)
                .With("MinSize", sizeof(TArtifactMetaHeader));
            return std::nullopt;
        }

        const auto* header = reinterpret_cast<const TArtifactMetaHeader*>(metaBlob.Begin());
        if (header->Signature != header->ExpectedSignature) {
            YT_TLOG_WARNING("Bad signature in artifact meta file")
                .With("FileName", metaFileName)
                .WithFormat("ExpectedSignature", "%X", header->ExpectedSignature)
                .WithFormat("Signature", "%X", header->Signature);
            return std::nullopt;
        }

        if (header->Version != header->ExpectedVersion) {
            YT_TLOG_WARNING("Incompatible version in artifact meta file")
                .With("FileName", metaFileName)
                .With("ExpectedVersion", header->ExpectedVersion)
                .With("Version", header->Version);
            return std::nullopt;
        }

        metaBlob = metaBlob.Slice(sizeof(TArtifactMetaHeader), metaBlob.Size());
        NProto::TArtifactKey key;
        if (!TryDeserializeProto(&key, metaBlob)) {
            YT_TLOG_WARNING("Failed to parse artifact meta file")
                .With("FileName", metaFileName);
            return std::nullopt;
        }

        return TArtifactKey(key);
    }

    void RemoveUnregisteredChunkFiles(const TCacheLocationPtr& location, TChunkId chunkId)
    {
        YT_ASSERT_INVOKER_AFFINITY(location->GetAuxPoolInvoker());

        YT_TLOG_INFO("Removing an unwanted unregistered chunk")
            .With("ChunkId", chunkId)
            .With("LocationId", location->GetId());

        auto guard = location->TryLockChunk(chunkId);
        YT_VERIFY(guard);
        std::move(guard).Release();
        location->RemoveChunkFiles(chunkId, /*force*/ true);
    }

    static i64 GetChunkMetaFileSizeEstimate(const TArtifactKey& key)
    {
        if (CanPrepareSingleChunk(key)) {
            auto miscExt = GetProtoExtension<TMiscExt>(key.chunk_specs(0).chunk_meta().extensions());
            return miscExt.meta_size() + miscExt.ByteSizeLong();
        } else {
            return sizeof(TArtifactMetaHeader) + key.ByteSizeLong();
        }
    }

    NDataNode::TArtifactCacheReaderConfigPtr GetArtifactCacheReaderConfig() const
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return ArtifactCacheReaderConfig_.Acquire();
    }

    void OnDynamicConfigChanged(
        const TClusterNodeDynamicConfigPtr& /*oldNodeConfig*/,
        const TClusterNodeDynamicConfigPtr& newNodeConfig)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        ArtifactCacheReaderConfig_.Store(newNodeConfig->DataNode->ArtifactCacheReader);

        ReconfigureLocations(newNodeConfig->DataNode->CacheLocation);
    }
};

////////////////////////////////////////////////////////////////////////////////

TArtifactCache::TArtifactCache(NDataNode::TDataNodeConfigPtr config, IBootstrap* bootstrap)
    : Impl_(New<TImpl>(config, bootstrap))
{ }

TArtifactCache::~TArtifactCache() = default;

void TArtifactCache::Initialize()
{
    Impl_->Initialize();
}

bool TArtifactCache::IsEnabled() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Impl_->IsEnabled();
}

std::vector<TArtifactPtr> TArtifactCache::GetArtifacts()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Impl_->GetArtifacts();
}

int TArtifactCache::GetArtifactCount()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Impl_->GetSize();
}

TFuture<void> TArtifactCache::RemoveArtifactsByLocation(const TCacheLocationPtr& location, bool forbidSlruResurrection)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Impl_->RemoveChunksByLocation(location, forbidSlruResurrection);
}

TFuture<TArtifactPtr> TArtifactCache::DownloadArtifact(
    const TArtifactKey& key,
    const TArtifactDownloadContext& artifactDownloadContext,
    TNonNullPtr<TCacheEventState> cacheEventState)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Impl_->DownloadArtifact(key, artifactDownloadContext, cacheEventState);
}

std::function<void(IOutputStream*)> TArtifactCache::MakeArtifactDownloadProducer(
    const TArtifactKey& key,
    const TArtifactDownloadContext& artifactDownloadContext)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Impl_->MakeArtifactDownloadProducer(key, artifactDownloadContext);
}

DELEGATE_BYREF_RO_PROPERTY(TArtifactCache, std::vector<TCacheLocationPtr>, Locations, *Impl_);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
