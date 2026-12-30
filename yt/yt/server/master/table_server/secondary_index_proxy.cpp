#include "private.h"
#include "secondary_index_proxy.h"
#include "secondary_index.h"

#include <yt/yt/server/master/cypress_server/cypress_manager.h>

#include <yt/yt/server/master/object_server/object_detail.h>

#include <yt/yt/server/master/table_server/replicated_table_node.h>
#include <yt/yt/server/master/table_server/table_manager.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/core/ytree/fluent.h>

namespace NYT::NTableServer {

using namespace NCellMaster;
using namespace NObjectClient;
using namespace NObjectServer;
using namespace NYson;
using namespace NYTree;
using namespace NServer;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = TableServerLogger;

////////////////////////////////////////////////////////////////////////////////

class TSecondaryIndexProxy
    : public TNonversionedObjectProxyBase<TSecondaryIndex>
{
public:
    using TNonversionedObjectProxyBase::TNonversionedObjectProxyBase;

private:
    using TBase = TNonversionedObjectProxyBase<TSecondaryIndex>;

    void ValidateRemoval() override
    {
        ValidatePermission(EPermissionCheckScope::This, EPermission::Remove);
    }

    void ListSystemAttributes(std::vector<TAttributeDescriptor>* attributes) override
    {
        const auto* secondaryIndex = GetThisImpl();

        attributes->push_back(EInternedAttributeKey::TableId);
        attributes->push_back(EInternedAttributeKey::TablePath);
        attributes->push_back(EInternedAttributeKey::IndexTableId);
        attributes->push_back(EInternedAttributeKey::IndexTablePath);
        attributes->push_back(EInternedAttributeKey::Kind);
        attributes->push_back(TAttributeDescriptor(EInternedAttributeKey::TableToIndexCorrespondence)
            .SetWritable(true)
            .SetReplicated(true));
        attributes->push_back(TAttributeDescriptor(EInternedAttributeKey::UnfoldedColumns)
            .SetPresent(secondaryIndex->UnfoldedColumns().has_value()));
        attributes->push_back(TAttributeDescriptor(EInternedAttributeKey::Predicate)
            .SetPresent(secondaryIndex->Predicate().has_value()));
        attributes->push_back(TAttributeDescriptor(EInternedAttributeKey::EvaluatedColumnsSchema)
            .SetPresent(secondaryIndex->EvaluatedColumnsSchema().operator bool()));

        TBase::ListSystemAttributes(attributes);
    }

    bool GetBuiltinAttribute(TInternedAttributeKey key, IYsonConsumer* consumer) override
    {
        const auto* secondaryIndex = GetThisImpl();

        const auto& cypressManager = Bootstrap_->GetCypressManager();
        const auto& tableManager = Bootstrap_->GetTableManager();

        switch (key) {
            case EInternedAttributeKey::TableId:
                BuildYsonFluently(consumer)
                    .Value(secondaryIndex->GetTableId());
                return true;

            case EInternedAttributeKey::TablePath:
                BuildYsonFluently(consumer)
                    .Value(cypressManager->GetNodePath(tableManager->GetTableNodeOrThrow(secondaryIndex->GetTableId()), /*transaction*/ nullptr));
                return true;

            case EInternedAttributeKey::IndexTableId:
                BuildYsonFluently(consumer)
                    .Value(secondaryIndex->GetIndexTableId());
                return true;

            case EInternedAttributeKey::IndexTablePath: {
                auto* indexTable = tableManager->FindTableNode(secondaryIndex->GetIndexTableId());

                BuildYsonFluently(consumer)
                    .Value(
                        indexTable
                            ? cypressManager->GetNodePath(indexTable, /*transaction*/ nullptr)
                            : FromObjectId(secondaryIndex->GetIndexTableId()));
                return true;
            }

            case EInternedAttributeKey::Kind:
                BuildYsonFluently(consumer)
                    .Value(secondaryIndex->GetKind());
                return true;

            case EInternedAttributeKey::Predicate:
                if (secondaryIndex->Predicate()) {
                    BuildYsonFluently(consumer)
                        .Value(*secondaryIndex->Predicate());
                    return true;
                }
                return false;

            case EInternedAttributeKey::UnfoldedColumns:
                if (const auto& unfoldedColumns = secondaryIndex->UnfoldedColumns()) {
                    BuildYsonFluently(consumer).DoMap([&] (TFluentMap fluent) {
                        fluent
                            .Item("table_column").Value(unfoldedColumns->TableColumn)
                            .Item("index_column").Value(unfoldedColumns->IndexColumn);
                    });
                    return true;
                }
                return false;

            case EInternedAttributeKey::TableToIndexCorrespondence:
                BuildYsonFluently(consumer)
                    .Value(secondaryIndex->GetTableToIndexCorrespondence());
                return true;

            case EInternedAttributeKey::EvaluatedColumnsSchema:
                if (secondaryIndex->EvaluatedColumnsSchema()) {
                    BuildYsonFluently(consumer)
                        .Value(*secondaryIndex->EvaluatedColumnsSchema());
                    return true;
                }
                return false;

            default:
                break;
        }

        return TBase::GetBuiltinAttribute(key, consumer);
    }

    bool SetBuiltinAttribute(TInternedAttributeKey key, const TYsonString& value, bool force) override
    {
        auto* secondaryIndex = GetThisImpl();

        switch (key) {
            case EInternedAttributeKey::TableToIndexCorrespondence: {
                const auto& tableManager = Bootstrap_->GetTableManager();
                const auto& multicellManager = Bootstrap_->GetMulticellManager();

                auto tableId = secondaryIndex->GetTableId();

                if (CellTagFromId(tableId) == multicellManager->GetCellTag()) {
                    auto* table = tableManager->FindTableNode(tableId);

                    YT_TLOG_ALERT_IF(!IsObjectAlive(table), "Failed to find indexed table of secondary index")
                        .With("TableId", tableId)
                        .With("IndexId", secondaryIndex->GetId());

                    THROW_ERROR_EXCEPTION_IF(
                        !IsObjectAlive(table),
                        "Failed to find table %v of secondary index %v",
                        tableId,
                        secondaryIndex->GetId());

                    table->ValidateAllTabletsUnmounted("Indexed table must be unmounted before index correspondence is changed");
                }

                auto newCorrespondence = ConvertTo<ETableToIndexCorrespondence>(value);

                THROW_ERROR_EXCEPTION_IF(newCorrespondence == ETableToIndexCorrespondence::Unknown,
                    "Cannot set secondary index correspondence to table to %Qlv",
                    ETableToIndexCorrespondence::Unknown);

                if (newCorrespondence == ETableToIndexCorrespondence::Injective &&
                    (secondaryIndex->GetKind() == ESecondaryIndexKind::Unique ||
                        secondaryIndex->GetKind() == ESecondaryIndexKind::Projection))
                {
                    THROW_ERROR_EXCEPTION("Secondary indices of %Qlv kind cannot have %Qlv correspondence",
                        secondaryIndex->GetKind(),
                        ETableToIndexCorrespondence::Injective);
                }

                secondaryIndex->SetTableToIndexCorrespondence(newCorrespondence);

                return true;
            }

            default:
                break;
        }

        return TBase::SetBuiltinAttribute(key, value, force);
    }
};

////////////////////////////////////////////////////////////////////////////////

IObjectProxyPtr CreateSecondaryIndexProxy(
    TBootstrap* bootstrap,
    TObjectTypeMetadata* metadata,
    TSecondaryIndex* secondaryIndex)
{
    return New<TSecondaryIndexProxy>(bootstrap, metadata, secondaryIndex);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableServer
