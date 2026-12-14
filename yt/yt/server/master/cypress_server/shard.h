#pragma once

#include "public.h"

#include <yt/yt/server/master/object_server/object_detail.h>

#include <yt/yt/server/master/security_server/public.h>

#include <yt/yt/core/yson/public.h>

#include <yt/yt/core/phoenix/type_decl.h>

#include <library/cpp/yt/memory/ref_tracked.h>

#include <library/cpp/yt/misc/property.h>

namespace NYT::NCypressServer {

////////////////////////////////////////////////////////////////////////////////

struct TCypressShardAccountStatistics
{
    int NodeCount = 0;

    bool IsZero() const;

    using TSaveContext = NCellMaster::TSaveContext;
    using TLoadContext = NCellMaster::TLoadContext;

    PHOENIX_DECLARE_TYPE(TCypressShardAccountStatistics, 0x34152dc8);
};

void Serialize(const TCypressShardAccountStatistics& statistics, NYson::IYsonConsumer* consumer);

TCypressShardAccountStatistics& operator+=(
    TCypressShardAccountStatistics& lhs,
    const TCypressShardAccountStatistics& rhs);
TCypressShardAccountStatistics operator+(
    const TCypressShardAccountStatistics& lhs,
    const TCypressShardAccountStatistics& rhs);

////////////////////////////////////////////////////////////////////////////////

//! A shard is effectively a Cypress subtree.
//! The root of a shard is either the global Cypress root or a portal exit.
class TCypressShard
    : public NObjectServer::TObject
    , public TRefTracked<TCypressShard>
{
public:
    using TAccountStatistics = THashMap<NSecurityServer::TAccountPtr, TCypressShardAccountStatistics>;
    DEFINE_BYREF_RW_PROPERTY(TAccountStatistics, AccountStatistics);

    DEFINE_BYVAL_RW_PROPERTY(TCypressNodeRawPtr, Root);

    DEFINE_BYVAL_RW_PROPERTY(std::string, Name);

public:
    using TObject::TObject;

    TCypressShardAccountStatistics ComputeTotalAccountStatistics() const;

    std::string GetLowercaseObjectName() const override;
    std::string GetCapitalizedObjectName() const override;

    NYPath::TYPath MaybeRewritePath(const NYPath::TYPath& path, bool useBetterCheckWhenRewritingPath);

private:
    PHOENIX_DECLARE_TYPE(TCypressShard, 0xe027abb2);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TCypressShard);
};

DEFINE_MASTER_OBJECT_TYPE(TCypressShard)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
