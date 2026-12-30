#pragma once

#include "public.h"

#include <yt/yt/ytlib/node_tracker_client/public.h>

#include <yt/yt/ytlib/misc/public.h>

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/chunk_client/chunk_replica.h>
#include <yt/yt/client/chunk_client/config.h>

#include <yt/yt/client/misc/config.h>
#include <yt/yt/client/misc/workload.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/concurrency/config.h>

#include <yt/yt/core/compression/public.h>

#include <yt/yt/core/misc/cache_config.h>
#include <yt/yt/core/misc/error.h>

#include <yt/yt/core/rpc/config.h>

#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/library/erasure/public.h>

#include <yt/yt/library/s3/config.h>

namespace NYT::NChunkClient {

////////////////////////////////////////////////////////////////////////////////

struct TRemoteReaderOptions
    : public virtual NYTree::TYsonStruct
{
    //! If |true| then the master may be asked for seeds.
    bool AllowFetchingSeedsFromMaster;

    //! Advertise current host as a P2P peer.
    bool EnableP2P;

    bool UseProxyingDataNodeService;

    REGISTER_YSON_STRUCT(TRemoteReaderOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TRemoteReaderOptions)

////////////////////////////////////////////////////////////////////////////////

struct TRemoteWriterOptions
    : public virtual TMemoryTrackedWriterOptions
{
    bool AllowAllocatingNewTargetNodes;
    std::string MediumName;
    TPlacementId PlacementId;

    REGISTER_YSON_STRUCT(TRemoteWriterOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TRemoteWriterOptions)

////////////////////////////////////////////////////////////////////////////////

struct TDispatcherDynamicConfig
    : public virtual NYTree::TYsonStruct
{
    std::optional<int> ChunkReaderPoolSize;

    REGISTER_YSON_STRUCT(TDispatcherDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDispatcherDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TDispatcherConfig
    : public virtual NYTree::TYsonStruct
{
    static constexpr int DefaultChunkReaderPoolSize = 8;
    int ChunkReaderPoolSize;

    TDispatcherConfigPtr ApplyDynamic(const TDispatcherDynamicConfigPtr& dynamicConfig) const;

    REGISTER_YSON_STRUCT(TDispatcherConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDispatcherConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMultiChunkWriterOptions
    : public virtual TEncodingWriterOptions
    , public virtual TRemoteWriterOptions
{
    static constexpr int InvalidTableIndex = -1;

    int ReplicationFactor;
    std::string Account;
    bool ChunksVital;
    bool ChunksMovable;
    bool ValidateResourceUsageIncrease;

    //! This field doesn't affect the behavior of writer.
    //! It is stored in table_index field of output_chunk_specs.
    int TableIndex;

    NErasure::ECodec ErasureCodec;
    bool EnableStripedErasure;

    //! Table and chunk schema might differ. By default they are assumed
    //! to be equal, this value overrides table schema, if set. Table schema
    //! cannot be stricter than chunk schema.
    NTableClient::TTableSchemaPtr TableSchema;

    NChunkClient::TConsistentReplicaPlacementHash ConsistentChunkReplicaPlacementHash;

    REGISTER_YSON_STRUCT(TMultiChunkWriterOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMultiChunkWriterOptions)

////////////////////////////////////////////////////////////////////////////////

struct TMultiChunkReaderOptions
    : public TRemoteReaderOptions
{
    bool KeepInMemory;

    REGISTER_YSON_STRUCT(TMultiChunkReaderOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMultiChunkReaderOptions)

////////////////////////////////////////////////////////////////////////////////

struct TMetaAggregatingWriterOptions
    : public TMultiChunkWriterOptions
{
    bool EnableSkynetSharing;
    int MaxHeavyColumns;
    bool AllowUnknownExtensions;
    std::optional<i64> MaxBlockCount;

    REGISTER_YSON_STRUCT(TMetaAggregatingWriterOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMetaAggregatingWriterOptions)

////////////////////////////////////////////////////////////////////////////////

struct TBlockCacheConfig
    : public virtual NYTree::TYsonStruct
{
    // TODO(akozhikhov): Use enumeration instead (same for dynamic config).
    TSlruCacheConfigPtr CompressedData;
    TSlruCacheConfigPtr UncompressedData;
    TSlruCacheConfigPtr HashTableChunkIndex;
    TSlruCacheConfigPtr XorFilter;
    TSlruCacheConfigPtr ChunkFragmentsData;
    TSlruCacheConfigPtr MinHashDigest;

    REGISTER_YSON_STRUCT(TBlockCacheConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBlockCacheConfig)

////////////////////////////////////////////////////////////////////////////////

struct TClientChunkMetaCacheConfig
    : public TSlruCacheConfig
{
    REGISTER_YSON_STRUCT(TClientChunkMetaCacheConfig);

    static void Register(TRegistrar)
    { }
};

DEFINE_REFCOUNTED_TYPE(TClientChunkMetaCacheConfig)

////////////////////////////////////////////////////////////////////////////////

struct TBlockCacheDynamicConfig
    : public virtual NYTree::TYsonStruct
{
    TSlruCacheDynamicConfigPtr CompressedData;
    TSlruCacheDynamicConfigPtr UncompressedData;
    TSlruCacheDynamicConfigPtr HashTableChunkIndex;
    TSlruCacheDynamicConfigPtr XorFilter;
    TSlruCacheDynamicConfigPtr ChunkFragmentsData;
    TSlruCacheDynamicConfigPtr MinHashDigest;

    REGISTER_YSON_STRUCT(TBlockCacheDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBlockCacheDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TChunkScraperConfig
    : public virtual NYTree::TYsonStruct
{
    //! Number of chunks scratched per one LocateChunks.
    int MaxChunksPerRequest;

    //! COMPAT(namorniradnug): enable by default in 25.4
    bool PrioritizeUnavailableChunks;

    REGISTER_YSON_STRUCT(TChunkScraperConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TChunkScraperConfig)

////////////////////////////////////////////////////////////////////////////////

struct TChunkTeleporterConfig
    : public virtual NYTree::TYsonStruct
{
    //! Maximum number of chunks to export/import per request.
    i64 MaxTeleportChunksPerRequest;

    // COMPAT(kvk1920)
    bool UseLazyTransactionExternalization;

    REGISTER_YSON_STRUCT(TChunkTeleporterConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TChunkTeleporterConfig)

////////////////////////////////////////////////////////////////////////////////

struct TS3MediumConfig
    : public NS3::TS3ConnectionConfig
{
    //! Name of the bucket to use.
    std::string Bucket;

    //! Credentials.
    std::string AccessKeyId;
    std::string SecretAccessKey;

    //! The prefix to the S3 object key. A trailing slash will be added, unless present.
    TString Prefix;

    REGISTER_YSON_STRUCT(TS3MediumConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TS3MediumConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMediumDirectorySynchronizerTestingConfig
    : public NYTree::TYsonStruct
{
    bool BypassCache;

    REGISTER_YSON_STRUCT(TMediumDirectorySynchronizerTestingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMediumDirectorySynchronizerTestingConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMediumDirectorySynchronizerConfig
    : public NYTree::TYsonStruct
{
    //! Interval between consequent directory updates.
    TDuration SyncPeriod;

    TMediumDirectorySynchronizerTestingConfigPtr Testing;

    REGISTER_YSON_STRUCT(TMediumDirectorySynchronizerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMediumDirectorySynchronizerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TChunkReplicaCacheDynamicConfig
    : public NYTree::TYsonStruct
{
    std::optional<TDuration> ExpirationTime;
    std::optional<TDuration> ExpirationSweepPeriod;
    std::optional<int> MaxChunksPerMasterLocate;
    std::optional<bool> EnableSequoiaReplicasLocate;
    std::optional<bool> EnableSequoiaJournalReplicasLocate;
    std::optional<bool> EnableSequoiaReplicasRefresh;
    std::optional<TDuration> SequoiaReplicasRefreshPeriod;
    std::optional<int> MaxChunksPerSequoiaRefreshRound;

    REGISTER_YSON_STRUCT(TChunkReplicaCacheDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TChunkReplicaCacheDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TChunkReplicaCacheConfig
    : public virtual NYTree::TYsonStruct
{
    TDuration ExpirationTime;
    TDuration ExpirationSweepPeriod;
    int MaxChunksPerMasterLocate;
    bool EnableSequoiaReplicasLocate;
    bool EnableSequoiaJournalReplicasLocate;
    bool EnableSequoiaReplicasRefresh;
    TDuration SequoiaReplicasRefreshPeriod;
    int MaxChunksPerSequoiaRefreshRound;

    TChunkReplicaCacheConfigPtr ApplyDynamic(const TChunkReplicaCacheDynamicConfigPtr& dynamicConfig) const;

    REGISTER_YSON_STRUCT(TChunkReplicaCacheConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TChunkReplicaCacheConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkClient
