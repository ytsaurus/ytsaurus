#include "master_table_schema.h"

#include "private.h"
#include "table_manager.h"

#include <yt/yt/server/master/cell_master/automaton.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/object_server/helpers.h>
#include <yt/yt/server/master/object_server/object_manager.h>

#include <yt/yt/server/master/security_server/account.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NTableServer {

using namespace NCellMaster;
using namespace NConcurrency;
using namespace NObjectClient;
using namespace NSecurityServer;
using namespace NTableClient;
using namespace NYson;

constinit const auto Logger = TableServerLogger;

////////////////////////////////////////////////////////////////////////////////

TMasterTableSchema::TMasterTableSchema(TMasterTableSchemaId id, TNativeTableSchemaToObjectMapIterator it)
    : TBase(id)
{
    SetNativeTableSchemaToObjectMapIterator(it);
}

TMasterTableSchema::TMasterTableSchema(TMasterTableSchemaId id, TCompactTableSchemaPtr schema)
    : TBase(id)
    , CompactTableSchema_(std::move(schema))
{
    SetForeign();
}

void TMasterTableSchema::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TBase>();

    registrar.VirtualField(
        /*tag*/ 1,
        "CompactTableSchema_",
        [] (TThis* this_, auto& context) {
            this_->CompactTableSchema_ = New<TCompactTableSchema>();
            NYT::Load(context, *this_->CompactTableSchema_);

            if (IsObjectAlive(this_)) {
                if (this_->IsNative()) {
                    const auto& tableManager = context.GetBootstrap()->GetTableManager();
                    this_->SetNativeTableSchemaToObjectMapIterator(tableManager->RegisterNativeSchema(this_, this_->CompactTableSchema_));
                } else {
                    // Imported schemas require no registration because reverse
                    // index for imported schemas is not necessary.
                }
            }
        },
        [] (const TThis* this_, auto& context) {
            NYT::Save(context, *this_->CompactTableSchema_);
        })();

    PHOENIX_REGISTER_FIELD(2, CellTagToExportCount_);
    PHOENIX_REGISTER_FIELD(3, ReferencingAccounts_);
}

const TCompactTableSchemaPtr& TMasterTableSchema::AsCompactTableSchema(bool crashOnZombie) const
{
    YT_VERIFY(IsObjectAlive(this) || !crashOnZombie);

    return CompactTableSchema_;
}

bool TMasterTableSchema::RefBy(TAccount* account, int delta)
{
    YT_VERIFY(delta > 0);

    auto [it, inserted] = ReferencingAccounts_.emplace(std::move(TAccountPtr(account)), delta);
    if (!inserted) {
        it->second += delta;
    }
    return inserted;
}

bool TMasterTableSchema::UnrefBy(TAccount* account, int delta)
{
    YT_VERIFY(delta > 0);

    auto it = ReferencingAccounts_.find(account);
    if (it == ReferencingAccounts_.end()) {
        YT_TLOG_ALERT("Attempting to unref schema by account that holds no recorded refs")
            .With("SchemaId", Id_)
            .With("Account", account->GetName());
        return false;
    }

    it->second -= delta;
    if (it->second == 0) {
        ReferencingAccounts_.erase(it);
        return true;
    }

    YT_TLOG_ALERT_UNLESS(it->second > 0, "Negative account ref count on schema detected")
        .With("SchemaId", Id_)
        .With("Account", account->GetName());
    return false;
}

bool TMasterTableSchema::IsExported(TCellTag cellTag) const
{
    auto it = CellTagToExportCount_.find(cellTag);
    if (it == CellTagToExportCount_.end()) {
        return false;
    }

    YT_VERIFY(it->second > 0);
    return true;
}

void TMasterTableSchema::AlertIfNonEmptyExportCount()
{
    if (!CellTagToExportCount_.empty()) {
        YT_TLOG_ALERT("Table schema being destroyed has non-empty export count")
            .With("SchemaId", GetId())
            .With("ExportCount", CellTagToExportCount_.size());
    }
}

i64 TMasterTableSchema::GetMasterMemoryUsage(TAccount* account) const
{
    return ReferencingAccounts_.contains(account) ? AsCompactTableSchema()->GetMemoryUsage() : 0;
}

i64 TMasterTableSchema::GetChargedMasterMemoryUsage(TAccount* account) const
{
    auto it = ChargedMasterMemoryUsage_.find(account);
    return it == ChargedMasterMemoryUsage_.end()
        ? i64(0)
        : it->second;
}

void TMasterTableSchema::SetChargedMasterMemoryUsage(TAccount* account, i64 usage)
{
    if (usage == 0) {
        ChargedMasterMemoryUsage_.erase(account);
        return;
    }

    auto [it, inserted] = ChargedMasterMemoryUsage_.emplace(account, usage);
    if (!inserted) {
        it->second = usage;
    }
}

TMasterTableSchema::TNativeTableSchemaToObjectMapIterator TMasterTableSchema::GetNativeTableSchemaToObjectMapIterator() const
{
    YT_VERIFY(IsNative());
    return NativeTableSchemaToObjectMapIterator_;
}

void TMasterTableSchema::SetNativeTableSchemaToObjectMapIterator(TNativeTableSchemaToObjectMapIterator it)
{
    YT_VERIFY(IsNative());
    NativeTableSchemaToObjectMapIterator_ = it;
    CompactTableSchema_ = it->first;
}

void TMasterTableSchema::ResetNativeTableSchemaToObjectMapIterator()
{
    NativeTableSchemaToObjectMapIterator_ = {};
    // NB: Retain CompactTableSchema_ for possible future snapshot serialization.
}

void TMasterTableSchema::ExportRef(TCellTag cellTag)
{
    YT_VERIFY(cellTag != NotReplicatedCellTagSentinel);

    auto [it, inserted] = CellTagToExportCount_.emplace(cellTag, 1);
    if (!inserted) {
        YT_VERIFY(it->second > 0);
        ++it->second;
    }

    YT_TLOG_DEBUG("Schema export counter incremented")
        .With("SchemaId", GetId())
        .With("CellTag", cellTag)
        .With("ExportCounter", it->second);
}

// NB: UnexportRef should be only called on native cells.
void TMasterTableSchema::UnexportRef(TCellTag cellTag, int decreaseBy)
{
    YT_VERIFY(cellTag != NotReplicatedCellTagSentinel);
    YT_VERIFY(CellTagToExportCount_);

    auto it = GetIteratorOrCrash(CellTagToExportCount_, cellTag);
    YT_VERIFY(it->second >= decreaseBy);

    it->second -= decreaseBy;

    YT_TLOG_DEBUG("Schema export counter decremented")
        .With("SchemaId", GetId())
        .With("CellTag", cellTag)
        .With("ExportCounter", it->second)
        .With("DecreaseBy", decreaseBy);

    if (it->second != 0) {
        return;
    }

    CellTagToExportCount_.erase(it);
}

PHOENIX_DEFINE_TYPE(TMasterTableSchema);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TMasterTableSchema);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableServer
