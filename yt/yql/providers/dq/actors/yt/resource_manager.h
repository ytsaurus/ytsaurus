#pragma once

#include <yt/yql/providers/dq/config/config.pb.h>

#include <yt/yql/providers/dq/task_runner/file_cache.h>

#include <library/cpp/yt/yson_string/string.h>

#include <contrib/ydb/library/actors/core/actor.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <library/cpp/threading/future/future.h>

#include <yql/essentials/providers/common/metrics/metrics_registry.h>

#include <util/system/file.h>

namespace NYql {
    namespace NCommonJobVars {
        extern const TString ACTOR_PORT;
        extern const TString GRPC_PORT;
        extern const TString MONITORING_PORT;
        extern const TString ACTOR_NODE_ID;
        extern const TString LOG_LEVEL;
        extern const TString ADDRESS_RESOLVER_CONFIG;
        extern const TString UDFS_PATH;
        extern const TString OPERATION_SIZE;
        extern const TString YT_COORDINATOR;
        extern const TString YT_BACKEND;
        extern const TString YT_FORCE_IPV4;
        extern const TString DQ_CLIQUE_ALIAS;
    }

    class ICoordinationHelper;

    struct TResourceFile
    {
        TString ObjectId;
        TString LocalFileName;
        TString ContentMd5;
        TMaybe<TString> RemoteFileName;
        THashMap<TString, TString> Attributes;
        TFile File;

        TResourceFile() { }
        TResourceFile(const TString& localFileName)
            : LocalFileName(localFileName)
            , File(LocalFileName, RdOnly | OpenExisting)
        { }

        TString GetRemoteFileName() const {
            if (RemoteFileName) {
                return *RemoteFileName;
            } else {
                auto pos = LocalFileName.rfind('/');
                return LocalFileName.substr(pos+1);
            }
        }
    };

    struct TResourceManagerOptions {
        NYql::NProto::TDqConfig::TYtBackend YtBackend;

        TString UploadPrefix;
        TString UploadClusterAddress;
        TString LockName;
        TString LogFile;

        TString TmpDir;
        IFileCache::TPtr FileCache;

        TVector<TResourceFile> Files;

        TMaybe<NThreading::TPromise<void>> Uploaded;

        TIntrusivePtr<NMonitoring::TDynamicCounters> Counters = MakeIntrusive<NMonitoring::TDynamicCounters>();

        bool ExitOnPingFail = false;

        int Capabilities = 0;
        int MaxRetries = -1;

        bool ForceIPv4 = false;

        std::optional<NYT::NYson::TYsonString> AddressResolverConfig;

        // Pinger
        TString DieOnFileAbsence; // see YQL-14099
        ui16 MonitoringPort = 0;

        // Cleaner
        TMaybe<int> KeepFirst;
        TDuration DropBefore;
        TMaybe<TString> KeepFilter;

        TMaybe<TString> AnnounceClusterName;

        TDuration TickInterval = TDuration::Seconds(5);

        size_t GetTargetCapacity() const;
    };

    NActors::IActor* CreateResourceManager(const TResourceManagerOptions& options, const TIntrusivePtr<ICoordinationHelper>& coordinator);

    // Clique-only clients can use CreateUploadCoordinationHelper.
    NActors::IActor* CreateResourceUploader(const TResourceManagerOptions& options, const TIntrusivePtr<ICoordinationHelper>& coordinator);

    NActors::IActor* CreateResourceDownloader(const TResourceManagerOptions& options, const TIntrusivePtr<ICoordinationHelper>& coordinator);

    NActors::IActor* CreateResourceCleaner(const TResourceManagerOptions& options, const TIntrusivePtr<ICoordinationHelper>& coordinator);

} // namespace NYql
