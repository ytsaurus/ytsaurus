#pragma once

#include <yt/yql/providers/dq/task_runner/file_cache.h>

#include <util/generic/list.h>

namespace NYql {

class TFileCache: public IFileCache {
public:
    explicit TFileCache(const TString& baseDir, i64 size);

    void AddFile(const TString& path, const TString& md5) override;

    TMaybe<TString> FindFile(const TString& fileId) override;
    TMaybe<TString> AcquireFile(const TString& fileId) override;
    void ReleaseFile(const TString& fileId) override;
    std::shared_ptr<const TString> AcquireFileLink(const TString& fileId, const TString& directory, TFileHandle&& directoryLock) override;

    void Walk(const std::function<void(const TString& objectId)>&) override;

    i64 FreeDiskSize() override;

    ui64 UsedDiskSize() override;

    bool Contains(const TString& objectId) override;

    TString GetDir() override {
        return BaseDir;
    };

private:
    // Shared by the cache entry and its private links. All updates are under Mutex.
    struct TLinkedGeneration: TSimpleRefCount<TLinkedGeneration> {
        ui64 Links = 0;
        ui64 DetachedSize = 0;
    };

    struct TFileObject {
        TString ObjectId;
        TString Name;
        ui64 Size = 0;
        ui64 LastAccess = 0;
        i64 UseCount = 0;
        TIntrusivePtr<TLinkedGeneration> Generation;
        TList<TString>::iterator Position;
    };

    struct TFileLink {
        TString Path;
        TString Directory;
        TFileHandle DirectoryLock;
        TIntrusivePtr<TLinkedGeneration> Generation;
    };
    struct TLease;

    TString BaseDir;
    TList<TString> LRU;
    THashMap<TString, TFileObject> Files;
    TList<TString> PendingLeaseCleanup;
    TList<TFileLink> PendingRemovals;
    ui64 UsedSize = 0;
    ui64 TotalSize = 0;

    TMutex Mutex;

    TString GetDir(const TString& md5) const;
    void Scan();
    void Clean();
    THashMap<TString, TFileObject>::iterator FindFileObject(const TString& fileId);
    void DropCacheCharge(const TFileObject& file);
    void RemoveFileLink(TList<TFileLink>* links);
    void RetryPendingRemoval();
};

} // namespace NYql
