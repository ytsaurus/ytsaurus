#pragma once

#include <contrib/ydb/core/protos/blobstorage_base3.pb.h>
#include <contrib/ydb/core/protos/blobstorage_config.pb.h>

namespace NKikimr::NCms {

using EPDiskStatus = NKikimrBlobStorage::EDriveStatus;
using EMaintenanceStatus = NKikimrBlobStorage::TMaintenanceStatus;

} // namespace NKikimr::NCms
