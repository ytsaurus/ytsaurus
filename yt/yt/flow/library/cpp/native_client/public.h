#pragma once

#include <yt/yt/flow/library/cpp/client/public.h>

#include <yt/yt/client/ypath/rich.h>

#include <library/cpp/yt/string/format.h>

#include <string>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Cypress attribute on a pipeline node that points to the vanilla operation
//! currently running it (a map with "alias" and optional "runtime_cluster").
//! Lets the runner find and shut down a previous launch before starting a new one.
inline constexpr TStringBuf CurrentVanillaOperationAttribute = "current_vanilla_operation";

//! Default alias for a Flow vanilla operation: pins the op to the (cluster, pipeline)
//! pair so a second launch of the same pipeline is rejected by the scheduler instead
//! of racing with a stray previous run.
inline std::string BuildVanillaOperationAlias(const NYPath::TRichYPath& pipelinePath)
{
    // The leading "*" is a YT scheduler convention — every operation alias must start with it.
    // The "<cluster>:<path>" body is the canonical short form of a rich YPath.
    return Format("*flow-runner %v:%v", pipelinePath.GetCluster().value_or(""), pipelinePath.GetPath());
}

////////////////////////////////////////////////////////////////////////////////

inline constexpr TStringBuf FailedMessagesTableName = "failed_messages";
inline constexpr TStringBuf RepairedMessagesTableName = "repaired_messages";
inline constexpr TStringBuf InputMessagesTableName = "input_messages";
inline constexpr TStringBuf CompactInputMessagesTableName = "compact_input_messages";
inline constexpr TStringBuf FrontierDeduplicationTableName = "frontier_deduplication";
inline constexpr TStringBuf FrontierDeduplicationRangesTableName = "frontier_deduplication_ranges";
inline constexpr TStringBuf CompactPartitionOutputMessagesTableName = "compact_partition_output_messages";
inline constexpr TStringBuf CompactOutputMessagesTableName = "compact_output_messages";
inline constexpr TStringBuf StatesTableName = "states";
inline constexpr TStringBuf PartitionStatesTableName = "partition_states";
inline constexpr TStringBuf KeyVisitorStatesTableName = "key_visitor_states";
inline constexpr TStringBuf TimersTableName = "timers";
//! Paged timer store (see library/cpp/computation/stores): timer rows in pages of a family,
//! page and family metadata, and the commit-ordered journal of metadata changes.
inline constexpr TStringBuf TimerPagesTableName = "timer_pages";
inline constexpr TStringBuf TimerPageMetaTableName = "timer_page_meta";
inline constexpr TStringBuf TimerPageJournalTableName = "timer_page_journal";
inline constexpr TStringBuf ControllerLogsTableName = "controller_logs";
inline constexpr TStringBuf LogsDirectoryName = "logs";
inline constexpr TStringBuf LogsTableName = "logs";
inline constexpr TStringBuf LogsMetaTableName = "logs_meta";
inline constexpr TStringBuf SourcesMetaTableName = "sources_meta";
inline constexpr TStringBuf FlowStateTableName = "flow_state";
inline constexpr TStringBuf FlowStateObsoleteTableName = "flow_state_obsolete";
inline constexpr TStringBuf FlowControlTableName = "flow_control";
inline constexpr TStringBuf PartitionTransactionsTableName = "partition_transactions";
inline constexpr TStringBuf LeasesTableName = "leases";
//! Holds one row per election group for the chaos election backend (see NChaosElection). Empty
//! under the Cypress backend, which locks a Cypress node instead.
inline constexpr TStringBuf LeaderElectionLockTableName = "leader_election_lock";

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
