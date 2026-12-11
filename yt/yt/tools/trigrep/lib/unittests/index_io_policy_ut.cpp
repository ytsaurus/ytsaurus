#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/tools/trigrep/lib/index/index_io_policy.h>

#include <library/cpp/yt/string/format.h>

#include <util/folder/tempdir.h>

#include <util/stream/file.h>

#include <util/system/file.h>
#include <util/system/fs.h>

#include <string>

#include <sys/stat.h>
#include <sys/sysmacros.h>

namespace NYT::NTrigrep::NIndex {
namespace {

////////////////////////////////////////////////////////////////////////////////

class TIndexIOPolicyTest
    : public ::testing::Test
{
protected:
    const TTempDir TempDir_;
    const std::string Root_ = TempDir_.Path().GetPath();
    const std::string SysfsRoot_ = Root_ + "/sys";
    const TFile Index_ = MakeIndexFile();

    std::string GetDeviceLink() const
    {
        struct stat status;
        YT_VERIFY(::fstat(Index_.GetHandle(), &status) == 0);
        return Format("%v/dev/block/%v:%v", SysfsRoot_, major(status.st_dev), minor(status.st_dev));
    }

    void WriteRotational(const std::string& deviceDirectory, const std::string& value) const
    {
        YT_VERIFY(NFs::MakeDirectoryRecursive(deviceDirectory + "/queue"));
        auto path = deviceDirectory + "/queue/rotational";
        TFileOutput output(path.c_str());
        output << value;
        output.Finish();
    }

    void MakeDiskDevice(const std::string& rotational) const
    {
        WriteRotational(GetDeviceLink(), rotational);
    }

    void MakePartitionDevice(const std::string& diskRotational) const
    {
        auto disk = SysfsRoot_ + "/devices/disk";
        WriteRotational(disk, diskRotational);
        YT_VERIFY(NFs::MakeDirectoryRecursive(disk + "/disk1"));
        YT_VERIFY(NFs::MakeDirectoryRecursive(SysfsRoot_ + "/dev/block"));
        YT_VERIFY(NFs::SymLink(disk + "/disk1", GetDeviceLink()));
    }

private:
    TFile MakeIndexFile() const
    {
        auto path = Root_ + "/node.debug.log.zst.trindex";
        TFileOutput(path.c_str()).Finish();
        return TFile(path.c_str(), OpenExisting | RdOnly);
    }
};

TEST_F(TIndexIOPolicyTest, ReadsRotationalFlagOfDevice)
{
    for (const auto& [flag, rotational] : {std::pair("1\n", true), std::pair("0\n", false)}) {
        MakeDiskDevice(flag);
        EXPECT_EQ(FindDeviceRotationalFlag(Index_, SysfsRoot_), rotational);
    }
}

TEST_F(TIndexIOPolicyTest, ReadsFlagOfPartitionDisk)
{
    MakePartitionDevice("0\n");
    EXPECT_EQ(FindDeviceRotationalFlag(Index_, SysfsRoot_), false);
}

TEST_F(TIndexIOPolicyTest, FindsNoFlagWithoutDeviceEntries)
{
    EXPECT_EQ(FindDeviceRotationalFlag(Index_, SysfsRoot_), std::nullopt);

    YT_VERIFY(NFs::MakeDirectoryRecursive(GetDeviceLink()));
    EXPECT_EQ(FindDeviceRotationalFlag(Index_, SysfsRoot_), std::nullopt);
}

TEST_F(TIndexIOPolicyTest, ResolvesAutoByDeviceType)
{
    EXPECT_EQ(ResolveIndexIOPolicy(EIndexIOPolicy::Auto, Index_, SysfsRoot_), EIndexIOPolicy::Hdd);

    MakeDiskDevice("0\n");
    EXPECT_EQ(ResolveIndexIOPolicy(EIndexIOPolicy::Auto, Index_, SysfsRoot_), EIndexIOPolicy::Ssd);
    EXPECT_EQ(ResolveIndexIOPolicy(EIndexIOPolicy::Hdd, Index_, SysfsRoot_), EIndexIOPolicy::Hdd);
}

TEST_F(TIndexIOPolicyTest, ResolvesAutoToHddOnRotationalDevice)
{
    MakePartitionDevice("1\n");
    ASSERT_EQ(FindDeviceRotationalFlag(Index_, SysfsRoot_), true);
    EXPECT_EQ(ResolveIndexIOPolicy(EIndexIOPolicy::Auto, Index_, SysfsRoot_), EIndexIOPolicy::Hdd);
    EXPECT_EQ(ResolveIndexIOPolicy(EIndexIOPolicy::Ssd, Index_, SysfsRoot_), EIndexIOPolicy::Ssd);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NIndex
