#pragma once

#include "private.h"

#include <yt/yt/core/ypath/public.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Storages/IStorage.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

const DB::ASTTableExpression* GetSingleTableExpressionOrThrow(const DB::ASTSelectQuery* select);
DB::ASTTableExpression* GetSingleTableExpressionOrThrow(DB::ASTSelectQuery* select);

////////////////////////////////////////////////////////////////////////////////

struct IStorageYtMaterializedView
{
    virtual IStorageDistributorPtr ResolveTargetDistributor(DB::ContextPtr context) const = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TMaterializedViewConfiguration
{
    std::string CreateStatement;
    std::string Creator;
    EMaterializedViewSourceType SourceType;
    NYPath::TYPath SourcePath;
    NYPath::TYPath TargetPath;
    NObjectClient::TObjectId SourceObjectId;
    bool Populate = false;
};

TMaterializedViewConfiguration BuildMaterializedViewConfiguration(
    const DB::ContextPtr& context,
    const DB::StoragePtr& table,
    const DB::ASTPtr& query);

void RegisterStorageYtMaterializedView(DB::StorageFactory& factory);

////////////////////////////////////////////////////////////////////////////////

//! CHYT-side counterpart of DB::StorageMaterializedView (TO-form only, no refresh).
//! The native storage resolves its target through the global context, which carries
//! no user identity: the target would be fetched under the root client, bypassing
//! the ACLs. This storage resolves the target with the query context.
DB::StoragePtr CreateStorageYtMaterializedView(
    const DB::StorageID& storageId,
    const DB::ASTCreateQuery& createQuery,
    NYPath::TYPath targetPath,
    DB::ContextPtr context);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
