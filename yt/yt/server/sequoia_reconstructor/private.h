#pragma once

#include <yt/yt/ytlib/sequoia_client/public.h>

#include <library/cpp/yt/logging/logger.h>

#include <library/cpp/yt/misc/enum.h>
#include <library/cpp/yt/misc/leaky_global.h>

namespace NYT::NSequoiaReconstructor {

////////////////////////////////////////////////////////////////////////////////

YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, SequoiaReconstructorLogger, "SequoiaReconstructor");

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EOutputTableType,
    (NodeIdToPath)
    (NodeForks)
    (NodeSnapshots)
    (ChildNodes)
    (ChildForks)
    (Acls)
    (Transactions)
    (TransactionDescendants)
    (DependentTransactions)
    (TransactionReplicas)
    (PathToNodeId)
    (PathForks)
    (PathToNodeChanges)
    (AclsDelta)
    (NodeIdToPathDelta)
    (PathToNodeIdDelta)
);

struct TQueueDeltaTable
{
    NSequoiaClient::ESequoiaTable Table;
    EOutputTableType Output;
};

inline constexpr TQueueDeltaTable QueueDeltaTables[] = {
    {NSequoiaClient::ESequoiaTable::Acls, EOutputTableType::AclsDelta},
    {NSequoiaClient::ESequoiaTable::NodeIdToPath, EOutputTableType::NodeIdToPathDelta},
    {NSequoiaClient::ESequoiaTable::PathToNodeId, EOutputTableType::PathToNodeIdDelta},
};

////////////////////////////////////////////////////////////////////////////////

struct TPathToNodeChangeRecord;

struct TRecordsConsumer;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSequoiaReconstructor
