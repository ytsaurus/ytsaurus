#pragma once

#include "public.h"

#include <yt/yt/core/ytree/yson_struct.h>

#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace NYT::NServer {

////////////////////////////////////////////////////////////////////////////////

struct TVersionedBlobStorageConfig
    : public NYTree::TYsonStruct
{
    TDuration RetentionPeriod;

    REGISTER_YSON_STRUCT(TVersionedBlobStorageConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TVersionedBlobStorageConfig)

struct TStoredBlob
{
    ui32 FormatVersion = 0;
    ui64 Generation = 0;
    std::string Data;
};

class TVersionedBlobStorage
{
public:
    TVersionedBlobStorage(std::string path, TVersionedBlobStorageConfigPtr config);

    void Save(ui32 formatVersion, std::string_view blob);

    std::optional<TStoredBlob> LoadLatest() const;
    std::vector<TStoredBlob> LoadCandidates() const;

private:
    const std::string Path_;
    const TVersionedBlobStorageConfigPtr Config_;

    bool DirectoryPrepared_ = false;

    void Rotate(ui64 currentGeneration) const;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NServer
