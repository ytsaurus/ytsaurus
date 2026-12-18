#pragma once

#include "input_store.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Deduplicates eligible input streams by per-source frontiers and delegates everything else to
//! |inputMessagesStore|. In shadow mode |inputMessagesStore| decides for every stream and the frontier
//! verdicts are only compared with its verdicts. In fallback mode, |inputMessagesStore| checks every
//! message not covered by a frontier and stores individual markers for all new messages.
IInputStorePtr CreateFrontierDeduplicationStore(
    TInputStoreContextPtr context,
    TDynamicInputStoreSpecPtr dynamicSpec,
    IInputStorePtr inputMessagesStore);

//! Returns the partitions whose frontier deduplication rows a completed partition deletes: its own and the
//! retired ones it still owns.
std::vector<TPartitionId> ListFrontierDeduplicationRowsToErase(
    const NTables::IFrontierDeduplicationTablePtr& table,
    const TPartition& partition);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
