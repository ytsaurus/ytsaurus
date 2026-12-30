#include "versioned_blob_storage.h"

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/misc/fs.h>

#include <library/cpp/digest/crc32c/crc32c.h>

#include <util/string/cast.h>

#include <algorithm>
#include <optional>
#include <string_view>

namespace NYT::NServer {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr std::string_view SnapshotPrefix = "blob-";
constexpr std::string_view SnapshotSuffix = ".snapshot";

const NLogging::TLogger Logger("VersionedBlobStorage");

#pragma pack(push, 1)

struct TSnapshotHeader
{
    static constexpr ui64 ExpectedSignature = 0x3130424c42565459ull; // YTVBLB01

    ui32 HeaderChecksum = 0;
    ui64 Signature = 0;
    ui32 FormatVersion = 0;
    ui64 Generation = 0;
    ui32 BodyChecksum = 0;
};

#pragma pack(pop)

static_assert(sizeof(TSnapshotHeader) == 28, "Binary size of versioned blob header has changed");

ui32 ComputeHeaderChecksum(const TSnapshotHeader& header)
{
    return Crc32c(
        reinterpret_cast<const char*>(&header) + sizeof(header.HeaderChecksum),
        sizeof(header) - sizeof(header.HeaderChecksum));
}

std::string GetSnapshotFileName(ui64 generation)
{
    return Format("blob-%v.snapshot", generation);
}

std::optional<ui64> ParseSnapshotFileName(const std::string& fileName)
{
    if (!fileName.starts_with(SnapshotPrefix) || !fileName.ends_with(SnapshotSuffix)) {
        return std::nullopt;
    }

    auto id = fileName.substr(
        SnapshotPrefix.size(),
        fileName.size() - SnapshotPrefix.size() - SnapshotSuffix.size());
    ui64 generation;
    if (!TryFromString(id, generation)) {
        return std::nullopt;
    }

    return generation;
}

std::vector<std::pair<ui64, std::string>> ListSnapshots(const std::string& directory)
{
    std::vector<std::pair<ui64, std::string>> result;
    if (!NFS::Exists(directory)) {
        return result;
    }

    for (const auto& fileName : NFS::EnumerateFiles(directory)) {
        if (auto generation = ParseSnapshotFileName(fileName)) {
            result.emplace_back(*generation, NFS::CombinePaths(directory, fileName));
        }
    }

    std::sort(result.begin(), result.end(), [] (const auto& lhs, const auto& rhs) {
        return lhs.first > rhs.first;
    });

    return result;
}

std::optional<TStoredBlob> ReadSnapshot(const std::string& path, ui64 expectedGeneration)
{
    try {
        TFile file(path.c_str(), OpenExisting | RdOnly | Seq);
        auto length = file.GetLength();
        if (length < static_cast<i64>(sizeof(TSnapshotHeader))) {
            return std::nullopt;
        }

        TSnapshotHeader header;
        file.Load(&header, sizeof(header));
        if (header.Signature != TSnapshotHeader::ExpectedSignature ||
            header.HeaderChecksum != ComputeHeaderChecksum(header) ||
            header.Generation != expectedGeneration)
        {
            return std::nullopt;
        }

        std::string body(static_cast<size_t>(length - sizeof(header)), '\0');
        file.Load(body.data(), body.size());
        if (header.BodyChecksum != Crc32c(body.data(), body.size())) {
            return std::nullopt;
        }

        return TStoredBlob{
            .FormatVersion = header.FormatVersion,
            .Generation = header.Generation,
            .Data = std::move(body),
        };
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to read versioned blob")
            .With("Path", path)
            .With(ex);

        return std::nullopt;
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TVersionedBlobStorageConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("retention_period", &TThis::RetentionPeriod)
        .Default(TDuration::Hours(24))
        .GreaterThan(TDuration::Zero());
}

TVersionedBlobStorage::TVersionedBlobStorage(std::string path, TVersionedBlobStorageConfigPtr config)
    : Path_(NFS::CombinePaths(path, "versioned_blobs"))
    , Config_(std::move(config))
{
    if (path.empty()) {
        THROW_ERROR_EXCEPTION("Versioned blob directory must not be empty");
    }

    YT_VERIFY(Config_);
}

void TVersionedBlobStorage::Save(ui32 formatVersion, std::string_view blob)
{
    if (!DirectoryPrepared_) {
        auto parentPath = NFS::GetDirectoryName(Path_);
        if (!NFS::Exists(parentPath)) {
            THROW_ERROR_EXCEPTION("Versioned blob parent directory does not exist")
                .With("path", parentPath);
        }

        NFS::MakeDirRecursive(Path_, /*mode*/ 0700);
        NFS::FlushDirectory(parentPath);
        NFS::CleanTempFiles(Path_);
        DirectoryPrepared_ = true;
    }

    auto snapshots = ListSnapshots(Path_);
    auto generation = snapshots.empty() ? 1 : snapshots.front().first + 1;
    if (generation == 0) {
        THROW_ERROR_EXCEPTION("Versioned blob generation overflow");
    }

    TSnapshotHeader header{};
    header.Signature = TSnapshotHeader::ExpectedSignature;
    header.FormatVersion = formatVersion;
    header.Generation = generation;
    header.BodyChecksum = Crc32c(blob.data(), blob.size());
    header.HeaderChecksum = ComputeHeaderChecksum(header);

    auto path = NFS::CombinePaths(Path_, GetSnapshotFileName(generation));
    auto temporaryPath = Format("%v%v", path, NFS::TempFileSuffix);
    try {
        {
            TFile file(temporaryPath.c_str(), CreateAlways | WrOnly | CloseOnExec | ARUser | AWUser);
            file.Write(&header, sizeof(header));
            file.Write(blob.data(), blob.size());
            file.Flush();
            file.Close();
        }

        NFS::Rename(temporaryPath, path);
        NFS::FlushDirectory(Path_);
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Failed to write versioned blob")
            .With("path", path)
            .With(ex);
    }

    try {
        Rotate(generation);
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to rotate versioned blobs")
            .With("Path", Path_)
            .With(ex);
    }
}

std::optional<TStoredBlob> TVersionedBlobStorage::LoadLatest() const
{
    auto snapshots = ListSnapshots(Path_);
    if (snapshots.empty()) {
        return std::nullopt;
    }

    const auto& [generation, path] = snapshots.front();
    auto candidate = ReadSnapshot(path, generation);
    if (!candidate) {
        YT_TLOG_WARNING("Ignoring invalid versioned blob")
            .With("Path", path);
    }

    return candidate;
}

std::vector<TStoredBlob> TVersionedBlobStorage::LoadCandidates() const
{
    std::vector<TStoredBlob> result;
    for (const auto& [generation, path] : ListSnapshots(Path_)) {
        if (auto candidate = ReadSnapshot(path, generation)) {
            result.push_back(std::move(*candidate));
        } else {
            YT_TLOG_WARNING("Ignoring invalid versioned blob")
                .With("Path", path);
        }
    }

    return result;
}

void TVersionedBlobStorage::Rotate(ui64 currentGeneration) const
{
    bool keptPreviousValid = false;
    auto deadline = TInstant::Now() - Config_->RetentionPeriod;
    for (const auto& [generation, path] : ListSnapshots(Path_)) {
        if (generation == currentGeneration) {
            continue;
        }

        if (!keptPreviousValid && ReadSnapshot(path, generation)) {
            keptPreviousValid = true;
            continue;
        }

        if (NFS::GetPathStatistics(path).ModificationTime < deadline) {
            NFS::Remove(path);
        }
    }

    NFS::FlushDirectory(Path_);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NServer
