#include "proportional_runner_executable.h"

#include <yql/essentials/utils/log/log.h>

#include <util/folder/tempdir.h>

#include <util/system/file.h>
#include <util/system/fs.h>
#include <util/system/fstat.h>
#include <util/system/flock.h>

#ifdef _unix_
#include <unistd.h>
#endif

#include <stdexcept>

namespace NYql::NTaskRunnerProxy {
namespace {

[[noreturn]] void ThrowMissingExecutable(const TString& objectId)
{
    throw std::runtime_error("Cannot find exe `" + objectId + "' in cache");
}

#ifdef _unix_
// Older unmarked directories may belong to a live runner from an earlier binary.
constexpr TStringBuf LeaseRoot = ".runner-pool-leases-locked";

TFileHandle OpenDirectory(const TFsPath& path)
{
    return TFileHandle(::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
}

bool CleanLeaseDirectoryIfUnlocked(const TFsPath& dir)
{
    auto owner = OpenDirectory(dir);
    if (!owner.IsOpen()) {
        const int error = LastSystemError();
        if (error == ENOENT || error == ENOTDIR || error == ELOOP) {
            return true;
        }
        ythrow TSystemError(error) << "Cannot open " << dir;
    }
    if (owner.Flock(LOCK_EX | LOCK_NB) != 0) {
        if (LastSystemError() == EWOULDBLOCK) {
            return false;
        }
        ythrow TSystemError() << "Cannot lock " << dir;
    }
    TVector<TFsPath> files;
    dir.List(files);
    if (files.size() > 1) {
        return true;
    }
    if (!files.empty()) {
        const TFileStat file(files.front(), /*nofollow*/ true);
        if (file.IsNull()) {
            ythrow TSystemError() << "Cannot stat " << files.front();
        }
        if (!file.IsFile()) {
            return true;
        }
        if (::unlink(files.front().c_str()) != 0) {
            ythrow TSystemError() << "Cannot unlink " << files.front();
        }
    }
    if (::rmdir(dir.c_str()) != 0) {
        ythrow TSystemError() << "Cannot remove " << dir;
    }
    return true;
}

bool TryCleanLeaseDirectory(const TFsPath& dir)
{
    try {
        return CleanLeaseDirectoryIfUnlocked(dir);
    } catch (const TSystemError& ex) {
        YQL_CLOG(WARN, ProviderDq) << "Cannot clean runner lease " << dir << ": " << ex.what();
        return false;
    }
}

bool IsLeaseDirectory(const TFsPath& root, const TFsPath& directory)
{
    // TTempDir::NewTempDir creates an immediate child named tmpXXXXXX.
    const auto name = directory.GetName();
    return name.size() == 9 && name.StartsWith("tmp") && directory == root.Child(name);
}

// A root scan at startup cleans candidates immediately. A root scan on heartbeat only queues them.
void ProcessLeaseCleanupPath(const TFsPath& root, TList<TString>* pending, bool atStartup)
{
    const TFsPath path(pending->front());
    try {
        auto rootLock = OpenDirectory(root);
        if (!rootLock.IsOpen()) {
            const int error = LastSystemError();
            if (error == ENOENT) {
                pending->pop_front();
                return;
            }
            ythrow TSystemError(error) << "Cannot open " << root;
        }
        // Exclude creators while listing or checking a possibly reused directory name.
        if (rootLock.Flock(LOCK_EX | LOCK_NB) != 0) {
            if (LastSystemError() == EWOULDBLOCK) {
                return;
            }
            ythrow TSystemError() << "Cannot lock " << root;
        }
        if (path == root) {
            TVector<TFsPath> dirs;
            root.List(dirs);
            TList<TString> candidates;
            for (const auto& dir : dirs) {
                if (IsLeaseDirectory(root, dir) && (!atStartup || !TryCleanLeaseDirectory(dir))) {
                    candidates.push_back(dir.GetPath());
                }
            }
            pending->splice(pending->end(), candidates);
        } else if (IsLeaseDirectory(root, path) && !TryCleanLeaseDirectory(path)) {
            return;
        }
        pending->pop_front();
    } catch (const TSystemError& ex) {
        YQL_CLOG(WARN, ProviderDq) << "Cannot clean abandoned runner leases in " << root << ": " << ex.what();
    }
}
#else
constexpr TStringBuf LeaseRoot = ".runner-pool-leases";
#endif

TTempDir MakeLeaseDirectory(IFileCache& cache, TFileHandle& owner)
{
    // The cache scans files at depth two. Porto can bind the executable's entire
    // parent directory, so give each executable a directory of its own at depth two.
    auto root = TFsPath(cache.GetDir()) / LeaseRoot;
    root.MkDirs(NFs::FP_SECRET_FILE);
#ifdef _unix_
    // Exclude cleanup until the new directory has its own lifetime lock.
    auto rootLock = OpenDirectory(root);
    if (!rootLock.IsOpen() || rootLock.Flock(LOCK_SH) != 0) {
        ythrow TSystemError() << "Cannot lock runner lease root " << root;
    }
#endif
    auto dir = TTempDir::NewTempDir(root.GetPath());
#ifdef _unix_
    owner = OpenDirectory(dir.Path());
    if (!owner.IsOpen() || owner.Flock(LOCK_EX) != 0) {
        ythrow TSystemError() << "Cannot lock runner lease directory " << dir.Name();
    }
#else
    Y_UNUSED(owner);
#endif
    return dir;
}

} // namespace

TList<TString> CleanAbandonedRunnerExecutableLeases(const TString& cacheDir)
{
#ifdef _unix_
    const auto root = TFsPath(cacheDir) / LeaseRoot;
    TList<TString> pending{root.GetPath()};
    ProcessLeaseCleanupPath(root, &pending, /*atStartup*/ true);
    return pending;
#else
    Y_UNUSED(cacheDir);
    return {};
#endif
}

void RetryRunnerExecutableLeaseCleanup(const TString& cacheDir, TList<TString>* pending)
{
#ifdef _unix_
    if (!pending->empty()) {
        ProcessLeaseCleanupPath(TFsPath(cacheDir) / LeaseRoot, pending, /*atStartup*/ false);
    }
#else
    Y_UNUSED(cacheDir, pending);
#endif
}

TProportionalExecutable AcquireProportionalExecutable(const IFileCache::TPtr& cache, const TString& objectId)
{
    // Missing versions can be requested repeatedly during rollout. Avoid filesystem work on that path.
    if (!cache->Contains(objectId)) {
        ThrowMissingExecutable(objectId);
    }
    TFileHandle lock;
    auto directory = MakeLeaseDirectory(*cache, lock);
    auto lease = cache->AcquireFileLink(objectId, directory.Name(), std::move(lock));
    if (!lease) {
        ThrowMissingExecutable(objectId);
    }
    directory.DoNotRemove();
    return lease;
}

} // namespace NYql::NTaskRunnerProxy
