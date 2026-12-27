#include "file_cache.h"

#include <yt/yql/providers/dq/task_runner/proportional_runner_executable.h>

#include <yql/essentials/utils/log/log.h>

#include <util/system/fs.h>
#include <util/system/file.h>
#include <util/folder/path.h>
#include <util/folder/iterator.h>
#include <util/generic/scope.h>
#include <util/generic/yexception.h>

#include <iterator>
#include <system_error>

namespace NYql {
namespace {

bool RemoveIfExists(const TString& path)
{
    if (NFs::Remove(path)) {
        return true;
    }
    return std::error_code(LastSystemError(), std::system_category()) == std::errc::no_such_file_or_directory;
}

} // namespace

TFileCache::TFileCache(const TString& baseDir, i64 size)
    : BaseDir(baseDir)
    , TotalSize(size)
{
    NFs::MakeDirectoryRecursive(BaseDir, NFs::FP_NONSECRET_FILE, false);

    BaseDir = TFsPath(BaseDir).RealPath().GetPath();

    PendingLeaseCleanup = NTaskRunnerProxy::CleanAbandonedRunnerExecutableLeases(BaseDir);
    Scan();
}

void TFileCache::Scan()
{
    TDirIterator it(
        BaseDir,
        TDirIterator::TOptions()
            .SetMaxLevel(2));

    TVector<TFileObject> allFiles;
    for (const auto& item : it) {
        if (item.fts_level != 2) {
            continue;
        }
        TFsPath path = item.fts_path;
        if (!path.IsFile()) {
            continue;
        }
        auto split = path.PathSplit();

        TFileObject file;
        file.ObjectId = TString(split[split.size() - 2]) + TString(split[split.size() - 1]);
        file.Name = TString(split[split.size() - 1]);
#ifdef _linux_
        file.LastAccess = item.fts_statp->st_atim.tv_sec;
#endif
        file.Size = item.fts_statp->st_size;

        UsedSize += file.Size;

        YQL_CLOG(DEBUG, ProviderDq) << file.Name << "|" << file.ObjectId;

        allFiles.emplace_back(std::move(file));
    }

    std::sort(allFiles.begin(), allFiles.end(), [](const auto&a, const auto& b) {
        return a.LastAccess < b.LastAccess;
    });

    TGuard<TMutex> guard(Mutex);
    for (auto& file : allFiles) {
        LRU.push_back(file.ObjectId);
        file.Position = --LRU.end();
        Files.insert(std::make_pair(file.ObjectId, file));
    }

    Clean();
}

i64 TFileCache::FreeDiskSize() {
    return TotalSize - UsedDiskSize();
}

ui64 TFileCache::UsedDiskSize() {
    TGuard<TMutex> guard(Mutex);
    return UsedSize;
}

void TFileCache::Clean() {
    RetryPendingRemoval();
    if (LRU.size() <= 2 || UsedSize <= TotalSize) {
        return;
    }

    // Keep the two newest entries even when an older file cannot be removed.
    const auto firstProtected = std::prev(LRU.end(), 2);
    for (auto it = LRU.begin(); it != firstProtected && UsedSize > TotalSize;) {
        const auto& objectId = *it;

        auto maybeFile = Files.find(objectId);
        if (maybeFile != Files.end()) {
            auto path = GetDir(objectId) + "/" + maybeFile->second.Name;

            YQL_CLOG(DEBUG, ProviderDq) << "Remove File " << path << " UsedSize " << ToString(UsedSize) << " FileSize " << ToString(maybeFile->second.Size);

            if (!RemoveIfExists(path)) {
                ++it;
                continue;
            }
            if (maybeFile->second.UseCount == 0) {
                DropCacheCharge(maybeFile->second);
                Files.erase(maybeFile);
            } else {
                maybeFile->second.Position = LRU.end();
            }
        }
        it = LRU.erase(it);
    }
}

TString TFileCache::GetDir(const TString& md5) const
{
    return BaseDir + "/" + md5.substr(0, md5.length() / 2);
}

void TFileCache::AddFile(const TString& path, const TString& objectId)
{
    auto dir = GetDir(objectId);
    NFs::MakeDirectoryRecursive(dir, NFs::FP_NONSECRET_FILE, false);

    auto newBaseName = objectId.substr(objectId.length() / 2);
    auto newName = dir + "/" + newBaseName;
#ifndef _win_
    chmod(path.c_str(), 0755);
#endif
    TFileObject file;
    file.LastAccess = 0; // unused
    file.Size = TFile(path, RdOnly).GetLength();
    file.Name = newBaseName;
    file.ObjectId = objectId;

    TList<TString> entry{objectId};
    TGuard<TMutex> guard(Mutex);
    auto [existing, inserted] = Files.try_emplace(objectId);
    if (!inserted && existing->second.Position != LRU.end()) {
        // Concurrent downloads from different sources share one cached object.
        guard.Release();
        if (path != newName) {
            NFs::Remove(path);
        }
        return;
    }

    // Publish the pathname and the LRU entry together with respect to pin and eviction.
    if (!NFs::Rename(path, newName)) {
        const int error = LastSystemError();
        if (inserted) {
            Files.erase(existing);
        }
        ythrow TSystemError(error) << "Cannot publish cached file " << path << " as " << newName;
    }

    file.UseCount = existing->second.UseCount;
    DropCacheCharge(existing->second);
    UsedSize += file.Size;
    LRU.splice(LRU.end(), entry);
    file.Position = std::prev(LRU.end());
    existing->second = std::move(file);
    Clean();

    YQL_CLOG(DEBUG, ProviderDq) << "FreeDiskSize/UsedDiskSize " << static_cast<i64>(TotalSize - UsedSize) << "/" << UsedSize;
}

THashMap<TString, TFileCache::TFileObject>::iterator TFileCache::FindFileObject(const TString& objectId)
{
    auto fileIt = Files.find(objectId);
    if (fileIt == Files.end() || fileIt->second.Position == LRU.end()) {
        return Files.end();
    }
    LRU.splice(LRU.end(), LRU, fileIt->second.Position);
    return fileIt;
}

TMaybe<TString> TFileCache::FindFile(const TString& objectId)
{
    TString fileName;
    {
        TGuard<TMutex> guard(Mutex);
        auto maybeFile = FindFileObject(objectId);
        if (maybeFile == Files.end()) {
            return { };
        }
        fileName = maybeFile->second.Name;
    }

    return {GetDir(objectId) + "/" + fileName};
}

TMaybe<TString> TFileCache::AcquireFile(const TString& objectId)
{
    TGuard<TMutex> guard(Mutex);
    auto fileIt = FindFileObject(objectId);
    if (fileIt == Files.end()) {
        return {};
    }
    TString path = GetDir(objectId) + "/" + fileIt->second.Name;
    ++fileIt->second.UseCount;
    return {std::move(path)};
}

void TFileCache::ReleaseFile(const TString& objectId) {
    TGuard<TMutex> guard(Mutex);
    auto maybeFile = Files.find(objectId);
    if (maybeFile != Files.end()) {
        maybeFile->second.UseCount = std::max((i64)0, maybeFile->second.UseCount-1);
        if (maybeFile->second.UseCount == 0 && maybeFile->second.Position == LRU.end()) {
            DropCacheCharge(maybeFile->second);
            Files.erase(maybeFile);
        }
    }
}

struct TFileCache::TLease {
    TIntrusivePtr<TFileCache> Cache;
    // One node, preallocated so the destructor can defer removal without allocating.
    TList<TFileLink> Link;

    ~TLease()
    {
        if (Cache) {
            TGuard<TMutex> guard(Cache->Mutex);
            Cache->RemoveFileLink(&Link);
        }
    }
};

std::shared_ptr<const TString> TFileCache::AcquireFileLink(const TString& objectId, const TString& directory, TFileHandle&& directoryLock)
{
    TGuard<TMutex> guard(Mutex);
    auto file = FindFileObject(objectId);
    if (file == Files.end()) {
        return {};
    }

    auto lease = std::make_shared<TLease>();
    auto& link = lease->Link.emplace_back();
    const TString source = GetDir(objectId) + "/" + file->second.Name;
    link.Directory = directory;
    link.Path = (TFsPath(directory) / TFsPath(source).GetName()).GetPath();
    link.Generation = file->second.Generation ? file->second.Generation : MakeIntrusive<TLinkedGeneration>();
    if (!NFs::HardLink(source, link.Path)) {
        ythrow TSystemError() << "Cannot pin executable " << objectId << " from " << source;
    }
    file->second.Generation = link.Generation;
    ++link.Generation->Links;
    link.DirectoryLock = std::move(directoryLock);
    lease->Cache = this;
    return {lease, &link.Path};
}

void TFileCache::DropCacheCharge(const TFileObject& file)
{
    // A live private link keeps this publication charged even after the same ID is republished.
    if (file.Generation && file.Generation->Links) {
        file.Generation->DetachedSize = file.Size;
    } else {
        UsedSize -= file.Size;
    }
}

void TFileCache::RetryPendingRemoval()
{
    // Bound the work on each publication or cache report; a persistent failure goes to the back.
    if (!PendingRemovals.empty()) {
        RemoveFileLink(&PendingRemovals);
    }
}

void TFileCache::RemoveFileLink(TList<TFileLink>* links)
{
    const auto& link = links->front();
    if (!RemoveIfExists(link.Path)) {
        PendingRemovals.splice(PendingRemovals.end(), *links, links->begin());
        return;
    }
    NFs::Remove(link.Directory);
    if (--link.Generation->Links == 0) {
        UsedSize -= link.Generation->DetachedSize;
    }
    links->pop_front();
}

bool TFileCache::Contains(const TString& objectId)
{
    TGuard<TMutex> guard(Mutex);
    return FindFileObject(objectId) != Files.end();
}

void TFileCache::Walk(const std::function<void(const TString& objectId)>& f)
{
    TList<TString> retry;
    {
        TGuard<TMutex> guard(Mutex);
        // The worker reports this list on every heartbeat, even with no new downloads.
        RetryPendingRemoval();
        for (const auto& objectId : LRU) {
            f(objectId);
        }
        if (PendingLeaseCleanup.empty()) {
            return;
        }
        retry.splice(retry.end(), PendingLeaseCleanup, PendingLeaseCleanup.begin());
    }
    Y_DEFER {
        if (!retry.empty()) {
            TGuard<TMutex> guard(Mutex);
            PendingLeaseCleanup.splice(PendingLeaseCleanup.end(), retry);
        }
    };
    NTaskRunnerProxy::RetryRunnerExecutableLeaseCleanup(BaseDir, &retry);
}

} // namespace NYql

