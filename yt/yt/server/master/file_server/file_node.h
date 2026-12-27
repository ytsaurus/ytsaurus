#pragma once

#include "public.h"

#include <yt/yt/server/master/chunk_server/chunk_owner_base.h>

#include <yt/yt/server/master/cypress_server/public.h>

#include <yt/yt/core/crypto/crypto.h>

namespace NYT::NFileServer {

////////////////////////////////////////////////////////////////////////////////

class TFileNode
    : public NChunkServer::TChunkOwnerBase
{
private:
    using TBase = NChunkServer::TChunkOwnerBase;

public:
    DEFINE_BYVAL_RW_PROPERTY(std::optional<NCrypto::TMD5Hasher>, MD5Hasher);

    TFileNode* GetTrunkNode();
    const TFileNode* GetTrunkNode() const;

public:
    using TBase::TBase;

    void EndUpload(const TEndUploadContext& context) override;
    void GetUploadParams(std::optional<NCrypto::TMD5Hasher>* md5Hasher) override;

private:
    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TFileNode, 0xab266359);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TFileNode);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFileServer

