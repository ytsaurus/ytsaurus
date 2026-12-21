#include <yt/yt/server/lib/misc/versioned_blob_storage.h>

#include <gtest/gtest.h>

#include <util/folder/tempdir.h>

#include <util/system/file.h>

#include <chrono>
#include <filesystem>
#include <string>

namespace NYT::NServer {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TVersionedBlobStorageTest, LoadsGenerationsNewestFirst)
{
    TTempDir directory;
    TVersionedBlobStorage storage(directory.Name(), New<TVersionedBlobStorageConfig>());

    storage.Save(/*formatVersion*/ 1, "first");
    storage.Save(/*formatVersion*/ 2, "second");

    auto latest = storage.LoadLatest();
    ASSERT_TRUE(latest);
    EXPECT_EQ(2u, latest->FormatVersion);
    EXPECT_EQ(2u, latest->Generation);
    EXPECT_EQ("second", latest->Data);

    auto candidates = storage.LoadCandidates();
    ASSERT_EQ(2, candidates.size());
    EXPECT_EQ(2u, candidates[0].FormatVersion);
    EXPECT_EQ(2u, candidates[0].Generation);
    EXPECT_EQ("second", candidates[0].Data);
    EXPECT_EQ(1u, candidates[1].Generation);
    EXPECT_EQ("first", candidates[1].Data);
}

TEST(TVersionedBlobStorageTest, IgnoresCorruptedLatestGeneration)
{
    TTempDir directory;
    TVersionedBlobStorage storage(directory.Name(), New<TVersionedBlobStorageConfig>());

    storage.Save(/*formatVersion*/ 1, "first");
    storage.Save(/*formatVersion*/ 1, "second");

    std::string path = directory.Path().Child("versioned_blobs").Child("blob-2.snapshot").GetPath();
    TFile file(path.c_str(), OpenExisting | RdWr);
    file.Seek(-1, sEnd);
    file.Write("X", 1);
    file.Close();

    EXPECT_FALSE(storage.LoadLatest());
    auto candidates = storage.LoadCandidates();
    ASSERT_EQ(1, candidates.size());
    EXPECT_EQ(1u, candidates[0].Generation);
    EXPECT_EQ("first", candidates[0].Data);
}

TEST(TVersionedBlobStorageTest, RejectsCorruptedHeader)
{
    TTempDir directory;
    TVersionedBlobStorage storage(directory.Name(), New<TVersionedBlobStorageConfig>());

    storage.Save(/*formatVersion*/ 1, "state");

    std::string path = directory.Path().Child("versioned_blobs").Child("blob-1.snapshot").GetPath();
    TFile file(path.c_str(), OpenExisting | RdWr);
    file.Seek(12, sSet);
    file.Write("X", 1);
    file.Close();

    EXPECT_TRUE(storage.LoadCandidates().empty());
}

TEST(TVersionedBlobStorageTest, KeepsOnePreviousValidGenerationPastRetention)
{
    TTempDir directory;
    auto config = New<TVersionedBlobStorageConfig>();
    config->RetentionPeriod = TDuration::Hours(1);
    TVersionedBlobStorage storage(directory.Name(), config);

    storage.Save(/*formatVersion*/ 1, "first");
    auto oldTime = std::filesystem::file_time_type::clock::now() - std::chrono::hours(2);
    std::string firstPath = directory.Path().Child("versioned_blobs").Child("blob-1.snapshot").GetPath();
    std::filesystem::last_write_time(firstPath, oldTime);

    storage.Save(/*formatVersion*/ 1, "second");
    std::string secondPath = directory.Path().Child("versioned_blobs").Child("blob-2.snapshot").GetPath();
    std::filesystem::last_write_time(secondPath, oldTime);

    storage.Save(/*formatVersion*/ 1, "third");

    auto candidates = storage.LoadCandidates();
    ASSERT_EQ(2, candidates.size());
    EXPECT_EQ(3u, candidates[0].Generation);
    EXPECT_EQ(2u, candidates[1].Generation);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NServer
