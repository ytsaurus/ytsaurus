#include <library/cpp/testing/unittest/registar.h>
#include <yt/yql/providers/dq/runtime/file_cache.h>
#include <yt/yql/providers/dq/task_runner/proportional_runner_executable.h>
#include <util/folder/tempdir.h>
#include <util/generic/scope.h>
#include <util/stream/file.h>
#include <util/system/fs.h>
#include <util/system/file.h>

#ifdef _unix_
#include <util/system/flock.h>

#include <csignal>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

using namespace NYql;

namespace {
    int fileNo = 1;

    TString GetFile(i64 size) {
        auto file = TFile(std::to_string(fileNo++), CreateAlways | RdWr);
        file.Resize(size);
        return file.GetName();
    }
}

Y_UNIT_TEST_SUITE(TestFileCache) {

Y_UNIT_TEST(Create) {
    NFs::RemoveRecursive("dir_create");
    TFileCache fc("dir_create", 10);

    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), 10);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 0);
}

Y_UNIT_TEST(Add) {
    NFs::RemoveRecursive("dir_add");
    TFileCache fc("dir_add", 100);
    fc.AddFile(GetFile(10), "1");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), 90);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 10);
    fc.AddFile(GetFile(5), "2");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), 85);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 15);
}

Y_UNIT_TEST(Find) {
    NFs::RemoveRecursive("dir_find");
    TFileCache fc("dir_find", 100);
    fc.AddFile(GetFile(10), "1");
    UNIT_ASSERT(fc.FindFile("1"));
    UNIT_ASSERT(!fc.FindFile("2"));
}

Y_UNIT_TEST(Evict) {
    NFs::RemoveRecursive("dir_evict");
    TFileCache fc("dir_evict", 20);
    fc.AddFile(GetFile(10), "1");
    fc.AddFile(GetFile(15), "2");
    // preserve 2 elements
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), -5);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 25);
    fc.AddFile(GetFile(2), "3");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), 3);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 17);
    fc.FindFile("2");
    fc.AddFile(GetFile(4), "4");
    UNIT_ASSERT(!fc.FindFile("3"));
}

Y_UNIT_TEST(AcquireRelease) {
    NFs::RemoveRecursive("dir_acquire");
    TFileCache fc("dir_acquire", 20);
    fc.AddFile(GetFile(10), "1");
    fc.AcquireFile("1");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), 10);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 10);
    fc.ReleaseFile("1");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), 10);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 10);
}

Y_UNIT_TEST(Acquire) {
    NFs::RemoveRecursive("dir_acquire");
    TFileCache fc("dir_acquire", 20);
    fc.AddFile(GetFile(10), "1");
    fc.AddFile(GetFile(15), "2");
    fc.AcquireFile("1");
    fc.AddFile(GetFile(2), "3");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), 8);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 12);
    fc.AddFile(GetFile(20), "4");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), -12);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 32);
    fc.ReleaseFile("1");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), -2);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 22);
}

Y_UNIT_TEST(AcquireSingleFile2Times) {
    NFs::RemoveRecursive("dir_acquire");
    TFileCache fc("dir_acquire", 20);
    fc.AddFile(GetFile(10), "1");
    fc.AddFile(GetFile(15), "2");
    fc.AcquireFile("1");
    fc.AcquireFile("1");
    fc.AddFile(GetFile(2), "3");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), 8);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 12);
    fc.AddFile(GetFile(20), "4");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), -12);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 32);
    fc.ReleaseFile("1");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), -12);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 32);
    fc.ReleaseFile("1");
    UNIT_ASSERT_EQUAL(fc.FreeDiskSize(), -2);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 22);
}

Y_UNIT_TEST(ContainsReleased) {
    NFs::RemoveRecursive("contains_released");
    TFileCache fc("contains_released", 20);
    fc.AddFile(GetFile(20), "1");
    fc.AcquireFile("1");
    fc.AddFile(GetFile(15), "2");
    fc.AddFile(GetFile(15), "3");
    THashSet<TString> objects;
    fc.Walk([&](const TString& objectId) {
        objects.insert(objectId);
    });
    UNIT_ASSERT(!objects.contains("1"));
    UNIT_ASSERT(!fc.Contains("1"));
    UNIT_ASSERT(objects.size() == 2);
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 20 + 15 + 15);
    fc.ReleaseFile("1");
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 15 + 15);
}

Y_UNIT_TEST(AddAfterRemoveAcquired) {
    NFs::RemoveRecursive("add_after_remote_acquired");
    TFileCache fc("add_after_remote_acquired", 20);
    fc.AddFile(GetFile(20), "1");
    fc.AcquireFile("1");
    fc.AddFile(GetFile(15), "2");
    fc.AddFile(GetFile(15), "3");
    UNIT_ASSERT(!fc.Contains("1"));
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 20 + 15 + 15);
    fc.AddFile(GetFile(20), "1");
    UNIT_ASSERT_EQUAL(fc.UsedDiskSize(), 20 + 15);
    UNIT_ASSERT(fc.Contains("1"));
    UNIT_ASSERT(fc.Contains("3"));
    UNIT_ASSERT(!fc.Contains("2"));
    fc.ReleaseFile("1");
    UNIT_ASSERT(fc.Contains("1"));
    UNIT_ASSERT(fc.Contains("3"));
    UNIT_ASSERT(!fc.Contains("2"));
}

Y_UNIT_TEST(ProportionalExecutableChargesEachLinkedGenerationOnce) {
    for (bool releaseOldFirst : {false, true}) {
        auto root = TTempDir::NewTempDir(NFs::CurrentWorkingDirectory());
        auto cache = MakeIntrusive<TFileCache>(root.Name(), 2);
        cache->AddFile(GetFile(2), "shared");
        auto old = NTaskRunnerProxy::AcquireProportionalExecutable(cache, "shared");
        auto same = NTaskRunnerProxy::AcquireProportionalExecutable(cache, "shared");
        // Legacy acquisitions are released by ID.
        UNIT_ASSERT(cache->AcquireFile("shared"));
        UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 2);

        cache->AddFile(GetFile(1), "a");
        cache->AddFile(GetFile(1), "b");
        UNIT_ASSERT(!cache->Contains("shared"));
        cache->AddFile(GetFile(3), "shared");
        auto latest = NTaskRunnerProxy::AcquireProportionalExecutable(cache, "shared");
        UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 2 + 3 + 1);
        cache->AddFile(GetFile(1), "c");
        cache->AddFile(GetFile(1), "d");
        UNIT_ASSERT(!cache->Contains("shared"));
        cache->ReleaseFile("shared");
        same.reset();
        UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 2 + 3 + 2);
        UNIT_ASSERT_VALUES_EQUAL(cache->FreeDiskSize(), -5);

        if (releaseOldFirst) {
            old.reset();
            UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 3 + 2);
            latest.reset();
        } else {
            latest.reset();
            UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 2 + 2);
            old.reset();
        }
        UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 2);
    }
}

Y_UNIT_TEST(EvictionUsesTheSizeOfSupersededRunnerFiles) {
    auto root = TTempDir::NewTempDir(NFs::CurrentWorkingDirectory());
    auto cache = MakeIntrusive<TFileCache>(root.Name(), 5);
    cache->AddFile(GetFile(4), "shared");
    auto old = NTaskRunnerProxy::AcquireProportionalExecutable(cache, "shared");
    cache->AddFile(GetFile(1), "a");
    cache->AddFile(GetFile(1), "b");
    UNIT_ASSERT(!cache->Contains("shared"));

    cache->AddFile(GetFile(1), "shared");
    UNIT_ASSERT(!cache->Contains("a"));
    UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 4 + 1 + 1);
    old.reset();
    UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 2);
    UNIT_ASSERT(cache->Contains("shared"));
}

#ifdef _unix_
Y_UNIT_TEST(FailedRunnerUnlinkKeepsChargeUntilRetry) {
    for (bool alreadyUnlinked : {false, true}) {
        auto root = TTempDir::NewTempDir(NFs::CurrentWorkingDirectory());
        const auto cacheDir = root.Path() / "cache";
        auto cache = MakeIntrusive<TFileCache>(cacheDir.GetPath(), 5);
        cache->AddFile(GetFile(4), "object");
        auto old = NTaskRunnerProxy::AcquireProportionalExecutable(cache, "object");
        const TFsPath path(*old);
        const auto directory = path.Parent();
        cache->AddFile(GetFile(1), "first");
        cache->AddFile(GetFile(1), "second");
        UNIT_ASSERT(!cache->Contains("object"));

        // An invalid parent makes unlink fail even when the tests run as root.
        const auto parked = root.Path() / "parked";
        directory.RenameTo(parked);
        TFileOutput(directory).Finish();
        old.reset();
        UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 6);
        cache->AddFile(GetFile(1), "third");
        UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 6);

        UNIT_ASSERT(NFs::Remove(directory.GetPath()));
        parked.RenameTo(directory);
        TFileCache reopened(cacheDir.GetPath(), 100);
        // Pending removal still owns the directory lock.
        UNIT_ASSERT(path.Exists());
        if (alreadyUnlinked) {
            UNIT_ASSERT(NFs::Remove(path.GetPath()));
        }
        cache->Walk([] (const TString&) { });
        UNIT_ASSERT(!directory.Exists());
        UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 2);
        cache->Walk([] (const TString&) { });
        UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 2);
    }
}

Y_UNIT_TEST(FailedCanonicalUnlinkPreservesEntryAndChargeUntilRetry) {
    for (bool alreadyUnlinked : {false, true}) {
        auto root = TTempDir::NewTempDir(NFs::CurrentWorkingDirectory());
        const auto cacheDir = root.Path() / "cache";
        auto cache = MakeIntrusive<TFileCache>(cacheDir.GetPath(), 5);
        const auto checkCache = [&] (ui64 expectedSize, const TVector<TString>& expectedIds) {
            UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), expectedSize);
            TVector<TString> ids;
            cache->Walk([&] (const TString& id) { ids.push_back(id); });
            UNIT_ASSERT_VALUES_EQUAL(ids, expectedIds);
        };
        cache->AddFile(GetFile(4), "object");
        auto lease = NTaskRunnerProxy::AcquireProportionalExecutable(cache, "object");
        const TFsPath canonical(*cache->FindFile("object"));
        const auto bucket = canonical.Parent();
        const auto parked = root.Path() / "parked";
        bucket.RenameTo(parked);
        // Removing the canonical path now fails with ENOTDIR.
        TFileOutput(bucket).Finish();

        cache->AddFile(GetFile(1), "first");
        cache->AddFile(GetFile(1), "second");
        cache->AddFile(GetFile(1), "third");
        checkCache(6, {"object", "second", "third"});
        lease.reset();
        checkCache(6, {"object", "second", "third"});

        UNIT_ASSERT(NFs::Remove(bucket.GetPath()));
        parked.RenameTo(bucket);
        UNIT_ASSERT(canonical.IsFile());
        if (alreadyUnlinked) {
            UNIT_ASSERT(NFs::Remove(canonical.GetPath()));
        }
        cache->AddFile(GetFile(1), "fourth");
        checkCache(3, {"second", "third", "fourth"});
        UNIT_ASSERT(!canonical.Exists());
    }
}
#endif

Y_UNIT_TEST(DuplicateDownloadPreservesCacheEntryAndAcquisition) {
    NFs::RemoveRecursive("duplicate_download");
    TFileCache fc("duplicate_download", 20);
    fc.AddFile(GetFile(20), "shared");
    const auto cached = fc.AcquireFile("shared");
    UNIT_ASSERT(cached);
    const auto duplicate = GetFile(20);
    fc.AddFile(duplicate, "shared");
    UNIT_ASSERT(!NFs::Exists(duplicate));
    UNIT_ASSERT_VALUES_EQUAL(fc.UsedDiskSize(), 20);
    TVector<TString> ids;
    fc.Walk([&] (const TString& id) { ids.push_back(id); });
    UNIT_ASSERT_VALUES_EQUAL(ids.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(ids.front(), "shared");

    fc.AddFile(GetFile(15), "second");
    fc.AddFile(GetFile(15), "third");
    UNIT_ASSERT(!fc.Contains("shared"));
    UNIT_ASSERT_VALUES_EQUAL(fc.UsedDiskSize(), 50);
    fc.ReleaseFile("shared");
    UNIT_ASSERT_VALUES_EQUAL(fc.UsedDiskSize(), 30);
}

Y_UNIT_TEST(FailedPublicationIsInvisibleAndCanBeRetried) {
    TTempDir root;
    const auto cacheDir = root.Path() / "cache";
    TFileCache cache(cacheDir.GetPath(), 10);
    const auto input = root.Path() / "input";
    TFileOutput(input).Write("data", 4);
    const auto destination = cacheDir / "a" / "b";
    // Rename of a file over a directory must fail.
    destination.MkDirs();
    UNIT_ASSERT_EXCEPTION_CONTAINS(cache.AddFile(input.GetPath(), "ab"), TSystemError, "Cannot publish cached file");
    UNIT_ASSERT(!cache.AcquireFile("ab"));
    UNIT_ASSERT_VALUES_EQUAL(cache.UsedDiskSize(), 0);

    UNIT_ASSERT(NFs::Remove(destination.GetPath()));
    cache.AddFile(input.GetPath(), "ab");
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(*cache.FindFile("ab")).ReadAll(), "data");
    UNIT_ASSERT_VALUES_EQUAL(cache.UsedDiskSize(), 4);
}

Y_UNIT_TEST(EvictionDuringLeaseDirectoryPreparationReportsCacheMiss) {
    class TEvictingCache : public TFileCache {
    public:
        using TFileCache::TFileCache;

        TString GetDir() override {
            AddFile(GetFile(1), "second");
            AddFile(GetFile(1), "third");
            return TFileCache::GetDir();
        }
    };

    auto root = TTempDir::NewTempDir(NFs::CurrentWorkingDirectory());
    auto cache = MakeIntrusive<TEvictingCache>(root.Name(), 2);
    cache->AddFile(GetFile(1), "object");
    UNIT_ASSERT_EXCEPTION_CONTAINS(NTaskRunnerProxy::AcquireProportionalExecutable(cache, "object"), std::runtime_error, "Cannot find exe");
    UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 2);
}

Y_UNIT_TEST(ProportionalExecutableUsesBasenameOfNestedCachePath) {
    TTempDir root;
    const auto cacheDir = root.Path() / "cache";
    auto cache = MakeIntrusive<TFileCache>(cacheDir.GetPath(), 10);
    (cacheDir / "bucket" / "dir").MkDirs();
    const auto input = root.Path() / "input";
    TFileOutput(input).Write("data", 4);
    cache->AddFile(input.GetPath(), "bucketdir/exe");

    const auto executable = NTaskRunnerProxy::AcquireProportionalExecutable(cache, "bucketdir/exe");
    UNIT_ASSERT_VALUES_EQUAL(TFsPath(*executable).GetName(), "exe");
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(*executable).ReadAll(), "data");
}

Y_UNIT_TEST(ProportionalExecutableSurvivesEvictionAndIsPrivateToItsOwners) {
    TTempDir root;
    const TString cacheDir = (root.Path() / "cache").GetPath();
    auto cache = MakeIntrusive<TFileCache>(cacheDir, 2);
    const auto add = [&] (const TString& id, char contents) {
        const auto input = root.Path() / id;
        TFileOutput(input).Write(&contents, 1);
        cache->AddFile(input.GetPath(), id);
    };
    add("object", 'a');
    auto first = NTaskRunnerProxy::AcquireProportionalExecutable(cache, "object");
    const TFsPath firstPath(*first);
    const TFsPath firstDir = firstPath.Parent();
    const TString basename = TFsPath(*cache->FindFile("object")).GetName();
    UNIT_ASSERT(firstPath.IsAbsolute());
    UNIT_ASSERT_VALUES_EQUAL(firstPath.GetName(), basename);
    UNIT_ASSERT_VALUES_EQUAL(firstDir.Parent().Parent().GetPath(), TFsPath(cacheDir).RealPath().GetPath());
    TVector<TFsPath> contents;
    firstDir.List(contents);
    UNIT_ASSERT_VALUES_EQUAL(contents.size(), 1);

    add("second", 'b');
    add("third", 'c');
    UNIT_ASSERT(!cache->FindFile("object"));
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(firstPath).ReadAll(), "a");
    // Another factory scanning this cache must see only canonical files.
    UNIT_ASSERT_VALUES_EQUAL(TFileCache(cacheDir, 2).UsedDiskSize(), 2);

    add("object", 'd');
    auto second = NTaskRunnerProxy::AcquireProportionalExecutable(cache, "object");
    const TFsPath secondDir = TFsPath(*second).Parent();
    UNIT_ASSERT(firstDir != secondDir);
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(*second).ReadAll(), "d");
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(firstPath).ReadAll(), "a");

    auto issued = first;
    first.reset();
    UNIT_ASSERT(firstPath.Exists());
    second.reset();
    UNIT_ASSERT(!secondDir.Exists());
    cache.Reset();
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(*issued).ReadAll(), "a");
    issued.reset();
    UNIT_ASSERT(!firstDir.Exists());
}

Y_UNIT_TEST(FailedProportionalExecutableLinkBalancesCacheReference) {
    TTempDir root;
    const auto cacheDir = root.Path() / "cache";
    auto cache = MakeIntrusive<TFileCache>(cacheDir.GetPath(), 2);
    const auto add = [&] (const TString& id) {
        const auto input = root.Path() / id;
        TFileOutput(input).Write("a", 1);
        cache->AddFile(input.GetPath(), id);
    };
    UNIT_ASSERT_EXCEPTION_CONTAINS(NTaskRunnerProxy::AcquireProportionalExecutable(cache, "missing"), std::runtime_error, "Cannot find exe");
    TVector<TFsPath> entries;
    cacheDir.List(entries);
    UNIT_ASSERT(entries.empty());
    add("object");
    const auto leaseRoot = TFsPath(*NTaskRunnerProxy::AcquireProportionalExecutable(cache, "object")).Parent().Parent();
    UNIT_ASSERT(NFs::Remove(*cache->FindFile("object")));
    UNIT_ASSERT_EXCEPTION_CONTAINS(NTaskRunnerProxy::AcquireProportionalExecutable(cache, "object"), TSystemError, "Cannot pin executable");
    TVector<TFsPath> leaseDirs;
    leaseRoot.List(leaseDirs);
    UNIT_ASSERT(leaseDirs.empty());
    add("second");
    add("third");
    UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 2);
}

#ifdef _unix_
Y_UNIT_TEST(WalkDiscoversStartupLeasesAfterRootRecovers) {
    TTempDir root;
    const auto cacheDir = root.Path() / "cache";
    const auto leaseRoot = cacheDir / ".runner-pool-leases-locked";
    const auto directory = leaseRoot / "tmp123456";
    directory.MkDirs();
    const auto executable = root.Path() / "exe";
    TFileOutput(executable).Write("data", 4);
    const auto link = directory / "exe";
    UNIT_ASSERT(NFs::HardLink(executable.GetPath(), link.GetPath()));

    // Opening the lease root as a directory fails even for a privileged worker.
    const auto parked = root.Path() / "parked";
    leaseRoot.RenameTo(parked);
    TFileOutput(leaseRoot).Finish();
    TFileCache reopened(cacheDir.GetPath(), 10);
    reopened.Walk([] (const TString&) { });
    UNIT_ASSERT(NFs::Remove(leaseRoot.GetPath()));
    parked.RenameTo(leaseRoot);

    TFile creator(leaseRoot.GetPath(), OpenExisting | RdOnly);
    creator.Flock(LOCK_SH | LOCK_NB);
    reopened.Walk([] (const TString&) { });
    UNIT_ASSERT(link.Exists());
    creator.Close();

    // Discovery queues the directory for a later heartbeat.
    reopened.Walk([] (const TString&) { });
    UNIT_ASSERT(link.Exists());
    reopened.Walk([] (const TString&) { });
    UNIT_ASSERT(!directory.Exists());
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(executable).ReadAll(), "data");
}

Y_UNIT_TEST(WalkRetriesStartupLeaseAfterPermissionsRecover) {
    // Exercise unlink without write permission and lstat without search permission.
    for (const mode_t mode : {0555, 0400}) {
        TTempDir root;
        const auto cacheDir = root.Path() / "cache";
        const auto directory = cacheDir / ".runner-pool-leases-locked" / "tmp123456";
        directory.MkDirs();
        const auto executable = root.Path() / "exe";
        TFileOutput(executable).Write("data", 4);
        const auto link = directory / "exe";
        UNIT_ASSERT(NFs::HardLink(executable.GetPath(), link.GetPath()));
        UNIT_ASSERT_VALUES_EQUAL(::chmod(directory.c_str(), mode), 0);
        Y_DEFER { ::chmod(directory.c_str(), 0700); };

        // A privileged process can remove the link during the startup sweep.
        const bool canRemove = ::access(directory.c_str(), W_OK | X_OK) == 0;
        TFileCache reopened(cacheDir.GetPath(), 10);
        UNIT_ASSERT_VALUES_EQUAL(directory.Exists(), !canRemove);
        if (!canRemove) {
            reopened.Walk([] (const TString&) { });
            UNIT_ASSERT_VALUES_EQUAL(::chmod(directory.c_str(), 0700), 0);
            UNIT_ASSERT(link.Exists());
        }
        reopened.Walk([] (const TString&) { });
        UNIT_ASSERT(!directory.Exists());
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(executable).ReadAll(), "data");
    }
}

Y_UNIT_TEST(WalkCollectsStartupLeaseAfterInheritedLockCloses) {
    TTempDir root;
    const auto cacheDir = root.Path() / "cache";
    const auto leaseRoot = cacheDir / ".runner-pool-leases-locked";
    const auto directory = leaseRoot / "tmp123456";
    directory.MkDirs();
    const auto executable = root.Path() / "exe";
    TFileOutput(executable).Write("data", 4);
    const auto link = directory / "exe";
    UNIT_ASSERT(NFs::HardLink(executable.GetPath(), link.GetPath()));

    // A forked child can keep the directory locked after the lease owner exits.
    TFile inherited(directory.GetPath(), OpenExisting | RdOnly);
    inherited.Flock(LOCK_EX | LOCK_NB);
    TFileCache reopened(cacheDir.GetPath(), 10);
    reopened.Walk([] (const TString&) { });
    UNIT_ASSERT(link.Exists());

    inherited.Close();
    // Creating another lease holds the shared root lock until its own lock is installed.
    TFile creating(leaseRoot.GetPath(), OpenExisting | RdOnly);
    creating.Flock(LOCK_SH | LOCK_NB);
    reopened.Walk([] (const TString&) { });
    UNIT_ASSERT(link.Exists());

    creating.Close();
    reopened.Walk([] (const TString&) { });
    UNIT_ASSERT(!directory.Exists());
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(executable).ReadAll(), "data");
}

Y_UNIT_TEST(ReopenCollectsKilledOwnersLeasesAndKeepsLiveOnes) {
    auto root = TTempDir::NewTempDir(NFs::CurrentWorkingDirectory());
    const auto cacheDir = root.Path() / "cache";
    auto cache = MakeIntrusive<TFileCache>(cacheDir.GetPath(), 2);
    cache->AddFile(GetFile(1), "live");
    cache->AddFile(GetFile(1), "dead");
    auto live = NTaskRunnerProxy::AcquireProportionalExecutable(cache, "live");
    // Only the issued lease still owns the cache.
    cache.Reset();

    const auto reportedPath = root.Path() / "dead-lease-path";
    const int pid = fork();
    UNIT_ASSERT(pid >= 0);
    if (pid == 0) {
        alarm(10);
        try {
            auto childCache = MakeIntrusive<TFileCache>(cacheDir.GetPath(), 2);
            auto dead = NTaskRunnerProxy::AcquireProportionalExecutable(childCache, "dead");
            childCache->AddFile(GetFile(1), "other1");
            childCache->AddFile(GetFile(1), "other2");
            if (childCache->Contains("dead")) {
                _exit(1);
            }
            TFileOutput(reportedPath).Write(*dead);
            raise(SIGKILL);
        } catch (...) {
        }
        _exit(1);
    }

    int status;
    while (waitpid(pid, &status, 0) < 0) {
        UNIT_ASSERT_VALUES_EQUAL(errno, EINTR);
    }
    UNIT_ASSERT(WIFSIGNALED(status));
    UNIT_ASSERT_VALUES_EQUAL(WTERMSIG(status), SIGKILL);
    const TFsPath abandoned(TFileInput(reportedPath).ReadAll());
    UNIT_ASSERT(abandoned.Exists());

    // An older binary may still hold a lease without a lock.
    const auto legacy = cacheDir / ".runner-pool-leases" / "tmp-old" / "exe";
    legacy.Parent().MkDirs();
    TFileOutput(legacy).Write("old", 3);
    const auto leaseRoot = abandoned.Parent().Parent();
    const auto unexpected = leaseRoot / "tmpnested" / "subdir" / "keep";
    unexpected.Parent().MkDirs();
    TFileOutput(unexpected).Write("keep", 4);
    const auto symlink = leaseRoot / "tmplinked" / "exe";
    symlink.Parent().MkDirs();
    UNIT_ASSERT_VALUES_EQUAL(::symlink(legacy.c_str(), symlink.c_str()), 0);

    TFileCache reopened(cacheDir.GetPath(), 2);
    UNIT_ASSERT(!abandoned.Parent().Exists());
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(*live).ReadAll().size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(legacy).ReadAll(), "old");
    UNIT_ASSERT_VALUES_EQUAL(TFileInput(unexpected).ReadAll(), "keep");
    UNIT_ASSERT(symlink.IsSymlink());
}
#endif

} // Y_UNIT_TEST_SUITE(TestFileCache) {

