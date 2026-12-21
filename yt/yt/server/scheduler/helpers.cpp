#include "helpers.h"

#include "public.h"
#include "private.h"
#include "operation.h"

#include <yt/yt/server/lib/scheduler/config.h>
#include <yt/yt/server/lib/scheduler/experiments.h>
#include <yt/yt/server/lib/scheduler/helpers.h>

#include <yt/yt/ytlib/chunk_client/input_chunk_slice.h>

#include <yt/yt/ytlib/node_tracker_client/helpers.h>

#include <yt/yt/ytlib/scheduler/helpers.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/security_client/helpers.h>

#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/client/api/transaction.h>

#include <yt/yt/core/ytree/node.h>
#include <yt/yt/core/ytree/serialize.h>

namespace NYT::NScheduler {

////////////////////////////////////////////////////////////////////////////////

using namespace NYTree;
using namespace NYPath;
using namespace NYson;
using namespace NObjectClient;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NConcurrency;
using namespace NSecurityClient;
using namespace NChunkClient;
using namespace NApi;
using namespace NLogging;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

void BuildMinimalOperationAttributes(TOperationPtr operation, TFluentMap fluent)
{
    fluent
        .Item("operation_type").Value(operation->GetType())
        .Item("start_time").Value(operation->GetStartTime())
        .Item("spec").Value(operation->GetSpecString())
        .Item("provided_spec").Value(operation->ProvidedSpecString())
        .Item("experiment_assignments").Value(operation->ExperimentAssignments())
        .Item("experiment_assignment_names").Value(operation->GetExperimentAssignmentNames())
        .Item("authenticated_user").Value(operation->GetAuthenticatedUser())
        .Item("mutation_id").Value(operation->GetMutationId())
        .Item("user_transaction_id").Value(operation->GetUserTransactionId())
        .Item("state").Value(operation->GetState())
        .Item("suspended").Value(operation->GetSuspended());
}

void BuildFullOperationAttributes(TOperationPtr operation, bool includeOperationId, bool includeHeavyAttributes, TFluentMap fluent)
{
    const auto& initializationAttributes = operation->ControllerAttributes().InitializeAttributes;
    const auto& prepareAttributes = operation->ControllerAttributes().PrepareAttributes;
    fluent
        .DoIf(includeOperationId, [&] (TFluentMap fluent) {
            fluent.Item("operation_id").Value(operation->GetId());
        })
        .Item("operation_type").Value(operation->GetType())
        .Item("start_time").Value(operation->GetStartTime())
        .Item("spec").Value(operation->GetSpecString())
        .Item("provided_spec").Value(operation->ProvidedSpecString())
        .Item("experiment_assignments").Value(operation->ExperimentAssignments())
        .Item("experiment_assignment_names").Value(operation->GetExperimentAssignmentNames())
        .Item("authenticated_user").Value(operation->GetAuthenticatedUser())
        .Item("mutation_id").Value(operation->GetMutationId())
        .Item("user_transaction_id").Value(operation->GetUserTransactionId())
        .DoIf(initializationAttributes && includeHeavyAttributes, [&] (TFluentMap fluent) {
            fluent
                .Item("unrecognized_spec").Value(initializationAttributes->UnrecognizedSpec)
                .Item("full_spec").Value(initializationAttributes->FullSpec);
        })
        .DoIf(static_cast<bool>(prepareAttributes), [&] (TFluentMap fluent) {
            fluent
                .Items(prepareAttributes);
        })
        .Item("task_names").Value(operation->GetTaskNames())
        .Do(BIND(&BuildMutableOperationAttributes, operation));
}

void BuildMutableOperationAttributes(TOperationPtr operation, TFluentMap fluent)
{
    fluent
        .Item("state").Value(operation->GetState())
        .Item("suspended").Value(operation->GetSuspended())
        .Item("events").Value(operation->Events())
        .Item("scheduling_attributes_per_pool_tree").Value(operation->GetSchedulingAttributesPerPoolTree())
        // COMPAT(omgronny)
        .Item("slot_index_per_pool_tree").Value(operation->GetSlotIndices())
        .DoIf(operation->Transactions().has_value(), [&] (TFluentMap fluent) {
            auto transactionIds = operation->Transactions()->ControllerTransactionIds;
            auto attributes = transactionIds.ToCypressAttributes();
            fluent.Items(*attributes);
        });
}

////////////////////////////////////////////////////////////////////////////////

std::string MakeOperationCodicil(TOperationId operationId)
{
    return Format("OperationId: %v", operationId);
}

TCodicilGuard MakeOperationCodicilGuard(TOperationId operationId)
{
    return TCodicilGuard(MakeOwningCodicilBuilder(MakeOperationCodicil(operationId)));
}

////////////////////////////////////////////////////////////////////////////////

TListOperationsResult ListOperations(
    TCallback<TObjectServiceProxy::TReqExecuteBatchPtr()> createBatchRequest)
{
    using NYT::ToProto;

    static const std::vector<TString> attributeKeys = {
        "state"
    };

    auto batchReq = createBatchRequest();

    for (int hash = 0x0; hash <= 0xFF; ++hash) {
        auto hashStr = Format("%02x", hash);
        auto req = TYPathProxy::List("//sys/operations/" + hashStr);
        req->set_limit(CypressNodeLimit);
        ToProto(req->mutable_attributes()->mutable_keys(), attributeKeys);
        batchReq->AddRequest(req, "list_operations_" + hashStr);
    }

    auto batchRsp = WaitFor(batchReq->Invoke())
        .ValueOrThrow();

    TListOperationsResult result;

    THashSet<TOperationId> operationIds;
    for (int hash = 0x0; hash <= 0xFF; ++hash) {
        auto rspOrError = batchRsp->GetResponse<TYPathProxy::TRspList>(
            "list_operations_" + Format("%02x", hash));

        if (rspOrError.FindMatching(NYTree::EErrorCode::ResolveError)) {
            continue;
        }

        auto hashBucketRsp = rspOrError.ValueOrThrow();

        try {
            auto hashBucketListNode = ConvertToNode(TYsonString(hashBucketRsp->value()));
            auto hashBucketList = hashBucketListNode->AsList();

            for (const auto& operationNode : hashBucketList->GetChildren()) {
                auto id = operationNode->GetValue<TOperationId>();
                YT_VERIFY((id.Underlying().Parts32[0] & 0xff) == hash);

                auto state = operationNode->Attributes().Get<EOperationState>("state");
                EmplaceOrCrash(operationIds, id);

                if (IsOperationInProgress(state)) {
                    result.OperationsToRevive.push_back({id, state});
                } else {
                    result.OperationsToArchive.push_back(id);
                }
            }
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Error parsing operations from //sys/operations/%02x", hash)
                .With(ex);
        }
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

struct TStatisticsDescription
{
    std::string Name;
    std::string Description;
    std::string Unit;
};

const std::vector<TStatisticsDescription>& GetOperationStatisticsDescriptions()
{
    static const std::vector<TStatisticsDescription> statisticsHints = {
        // Timeline.
        {"time/total", "Time from the moment of job creation until the scheduler receives information about its completion or failure", "ms"},
        {"time/wait_for_resources", "Time from the moment of job creation until the job starts", "ms"},
        {"time/prepare", "Time of job preparation before the job proxy is launched", "ms"},
        {"time/artifacts_download", "Job's artifact files downloading to the chunk cache duration", "ms"},
        {"time/prepare_layers", "Job layer preparation duration", "ms"},
        {"time/prepare_root_fs", "Root Porto volume preparation duration", "ms"},
        {"time/validate_root_fs", "Root FS validation duration", "ms"},
        // COMPAT(krasovav): Remove this statistic after it's no longer used
        {"time/prepare_tmpfs", "Tmpfs porto volumes preparation duration", "ms"},
        {"time/prepare_non_root_volumes", "Non-root porto volumes preparation duration", "ms"},
        {"time/link_volumes", "Porto volumes linking duration", "ms"},
        {"time/gpu_check", "GPU liveness check duration", "ms"},
        {"time/exec", "Time from the start to the end of job_proxy process", "ms"},
        {"time/artifacts_caching", "Job's artifact files downloading to the chunk cache duration", "ms"},

        {"user_job/finalization_time", "Finalization time of the process after closing stderr and stdout pipes", "ms"},

        // Data I/O.
        {"data/input/chunk_count", "Data slices read by job", "pieces"},
        {"data/input/row_count", "Number of rows read by job", "pieces"},
        {"data/input/compressed_data_size", "Compressed size of blocks read by job", "bytes"},
        {"data/input/uncompressed_data_size", "Uncompressed size of blocks read by job", "bytes"},
        {"data/input/data_weight", "Logical size of data read by job", "bytes"},
        {"data/input/not_fully_consumed", "1 if job has not read the whole input, 0 otherwise", ""},
        {"data/input/regular_disk_space", "Not used", ""},
        {"data/input/erasure_disk_space", "Not used", ""},
        {"data/input/unmerged_data_weight", "Only for dynamic tables, logical size of unmerged data read by job", "bytes"},
        {"data/input/unmerged_row_count", "Only for dynamic tables, number of unmerged rows read by job", "pieces"},
        {"data/input/encoded_row_batch_count", "Only for arrow input format, number of encoded row batches", "pieces"},
        {"data/input/encoded_columnar_batch_count", "Only for arrow input format, number of encoded columnar batches", "pieces"},

        {"data/output/*/chunk_count", "Number of chunks written to the output table", "pieces"},
        {"data/output/*/row_count", "Number of rows written to the output table", "pieces"},
        {"data/output/*/compressed_data_size", "Compressed size of blocks written to the output table", "bytes"},
        {"data/output/*/uncompressed_data_size", "Uncompressed size of blocks written to the output table", "bytes"},
        {"data/output/*/data_weight", "Logical size of data written to the output table", "bytes"},
        {"data/output/*/regular_disk_space", "Only for tables with erasure_codec == none, equals to compressed_data_size + size of the chunk metadata", "bytes"},
        {"data/output/*/erasure_disk_space", "Only for tables with erasure_codec != none, equals to compressed_data_size + size of parity blocks", "bytes"},
        {"data/output/*/unmerged_data_weight", "Only for dynamic tables, logical size of unmerged data written to the output table", "bytes"},
        {"data/output/*/unmerged_row_count", "Only for dynamic tables, number of unmerged rows written to the output table", "pieces"},
        {"data/output/*/encoded_row_batch_count", "Number of encoded row batches", "pieces"},
        {"data/output/*/encoded_columnar_batch_count", "Number of encoded columnar batches", "pieces"},

        {"latency/input/time_to_first_read_batch", "Time to first read input batch", "ms"},
        {"latency/input/time_to_first_written_batch", "Time to first written input batch", "ms"},
        {"latency/output/*/time_to_first_read_batch", "Time to first read output batch", "ms"},
        {"latency/output/total/min_time_to_first_read_batch", "Minimal time to first read output batch", "ms"},

        // Network I/O.
        {"exec_agent/traffic/*_to_*", "Data volume transferred between these datacenters", "bytes"},
        {"exec_agent/traffic/duration_ms", "Time during which data was being transferred", "ms"},
        {"exec_agent/traffic/inbound/from_*", "Volume of exec agent's inbound traffic from this data center, typically, job artifacts", "bytes"},
        {"exec_agent/traffic/outbound/to_*", "Volume of exec agent's outbound traffic to this data center", "bytes"},

        // Artifacts Cache.
        {"exec_agent/artifacts/cache_bypassed_artifacts_size", "Size of artifacts with bypass_artifact_cache == true", "bytes"},
        {"exec_agent/artifacts/cache_hit_artifacts_size", "Size of artifacts retrieved from cache (excluding ones awaited while another job was fetching them)", "bytes"},
        {"exec_agent/artifacts/cache_miss_artifacts_size", "Size of artifacts that were not found in cache", "bytes"},
        {"exec_agent/artifacts/files_cached_size", "Total bytes of files served from cache (from memory or disk, including files awaited while another job was fetching them)", "bytes"},
        {"exec_agent/artifacts/files_chunk_cache_async_hit_size", "Total bytes of files awaited while another job was fetching them into the chunk cache", "bytes"},
        {"exec_agent/artifacts/files_downloaded_size", "Total bytes of files downloaded from data nodes", "bytes"},
        {"exec_agent/artifacts/files_copied_size", "Total bytes of files copied from cache to sandbox", "bytes"},
        {"exec_agent/artifacts/files_downloaded_total_duration", "Sum of per-file download durations", "ms"},
        {"exec_agent/artifacts/files_copied_total_duration", "Sum of per-file copy durations", "ms"},
        {"exec_agent/artifacts/files_chunk_cache_async_hit_total_duration", "Sum of per-file durations of awaiting a concurrent fetch into the chunk cache", "ms"},
        {"exec_agent/artifacts/layers_cached_size", "Total bytes of layers served from cache (including layers awaited while another job was inserting or fetching them)", "bytes"},
        {"exec_agent/artifacts/layers_layer_cache_hit_size", "Total bytes of layers served from the layer volume cache", "bytes"},
        {"exec_agent/artifacts/layers_chunk_cache_hit_size", "Total bytes of layers served from the local chunk cache", "bytes"},
        {"exec_agent/artifacts/layers_layer_cache_async_hit_size", "Total bytes of layers awaited while another job was inserting them into the layer volume cache", "bytes"},
        {"exec_agent/artifacts/layers_chunk_cache_async_hit_size", "Total bytes of layers awaited while another job was fetching them into the chunk cache", "bytes"},
        {"exec_agent/artifacts/layers_downloaded_size", "Total bytes of layers fetched over the network", "bytes"},
        {"exec_agent/artifacts/layers_imported_size", "Total bytes of layers imported into porto", "bytes"},
        {"exec_agent/artifacts/layers_downloaded_total_duration", "Sum of per-layer download durations", "ms"},
        {"exec_agent/artifacts/layers_import_total_duration", "Sum of per-layer import durations into porto", "ms"},
        {"exec_agent/artifacts/layers_layer_cache_async_hit_total_duration", "Sum of per-layer durations of awaiting a concurrent insertion into the layer volume cache", "ms"},
        {"exec_agent/artifacts/layers_chunk_cache_async_hit_total_duration", "Sum of per-layer durations of awaiting a concurrent fetch into the chunk cache", "ms"},

        // Job Memory.
        {"job/memory/major_page_faults", "Major page faults by the job", "pieces"},
        {"job/memory/rss", "Resident memory usage by the job", "bytes"},
        {"job/memory/mapped_file", "Mapped files usage by the job", "bytes"},

        // Job CPU.
        {"job/cpu/user", "User mode CPU time by the job", "ms"},
        {"job/cpu/system", "Kernel mode CPU time by the job", "ms"},

        // Job Block I/O.
        {"job/block_io/bytes_written", "Bytes written to local disks by the job", "bytes"},
        {"job/block_io/bytes_read", "Bytes read from local disks by the job", "bytes"},
        {"job/block_io/io_read", "Number of reads from local disks by the job", "pieces"},
        {"job/block_io/io_write", "Number of writes to local disks by the job", "pieces"},

        // Job Proxy Memory.
        {"job_proxy/cumulative_estimated_memory", "Memory for the job proxy estimated by scheduler/controller agent multiplied by job length in seconds", "bytes * sec"},
        {"job_proxy/cumulative_memory_mb_sec", "Integral of the memory used", "MB*sec"},
        {"job_proxy/cumulative_max_memory", "Maximum amount of memory used by the job proxy process multiplied by job length in seconds", "bytes * sec"},
        {"job_proxy/cumulative_memory_reserve", "Amount of memory reserved for job proxy at the time of start multiplied by job length in seconds", "bytes * sec"},
        {"job_proxy/estimated_memory", "Memory for the job proxy estimated by scheduler/controller agent", "bytes"},
        {"job_proxy/memory_reserve_factor_x10000", "Internal statistic", ""},
        {"job_proxy/max_memory", "Maximum amount of memory used by the job proxy process", "bytes"},
        {"job_proxy/memory_reserve", "Amount of memory guaranteed for the job proxy at the time of start", "bytes"},

        // Job Proxy CPU.
        // TODO(renadeen): Maybe elaborate on CPU monitor's statistics?
        {"job_proxy/aggregated_max_cpu_usage_x100", "Internal statistic of job CPU monitor", ""},
        {"job_proxy/aggregated_smoothed_cpu_usage_x100", "Internal statistic of job CPU monitor", ""},
        {"job_proxy/aggregated_preemptible_cpu_x100", "Internal statistic of job CPU monitor", ""},
        {"job_proxy/aggregated_preempted_cpu_x100", "Internal statistic of job CPU monitor", ""},
        {"job_proxy/preemptible_cpu_x100", "Internal statistic of job CPU monitor", ""},
        {"job_proxy/smoothed_cpu_usage_x100", "Internal statistic of job CPU monitor", ""},

        {"job_proxy/cpu/burst", "Burst CPU time of the job proxy process", "ms"},
        {"job_proxy/cpu/user", "User mode CPU time of the job proxy process", "ms"},
        {"job_proxy/cpu/system", "Kernel mode CPU time of the job proxy process", "ms"},
        {"job_proxy/cpu/wait", "Wait CPU time of the job proxy process", "ms"},
        {"job_proxy/cpu/throttled", "Throttled CPU time of the job proxy process", "ms"},
        {"job_proxy/cpu/cfs_throttled", "Throttled CPU time of the job proxy process computed in a completely fair scheduler way", "ms"},
        {"job_proxy/cpu/peak_thread_count", "Maximum number of threads used by the job proxy process", "pieces"},
        {"job_proxy/cpu/context_switches", "Number of context switches performed by the job proxy process", "pieces"},

        // Job Proxy Network I/O.
        {"job_proxy/traffic/*_to_*", "Data volume transferred between these datacenters", "bytes"},
        {"job_proxy/traffic/duration_ms", "Time during which data was being transferred", "ms"},
        {"job_proxy/traffic/inbound/from_*", "Volume of job proxy's inbound traffic from this data center, typically, job's input", "bytes"},
        {"job_proxy/traffic/outbound/to_*", "Volume of job proxy's outbound traffic to this data center, typically, job's output", "bytes"},

        // Job Proxy Block I/O.
        {"job_proxy/block_io/bytes_written", "Bytes written by the job proxy process to the local block device", "bytes"},
        {"job_proxy/block_io/bytes_read", "Bytes read by the job proxy process from the local block device", "bytes"},
        {"job_proxy/block_io/io_read", "Number of reads from the local block device by the job proxy process", "pieces"},
        {"job_proxy/block_io/io_write", "Number of writes to the local block device by the job proxy process", "pieces"},
        {"job_proxy/block_io/io_total", "Number of input/output operations with the local block device by the job proxy process", "pieces"},

        // User Job Memory.
        {"user_job/current_memory/major_page_faults", "Major page faults in the user process", "pieces"},
        {"user_job/current_memory/rss", "Current resident memory usage in the user process", "bytes"},
        {"user_job/current_memory/mapped_file", "Current mapped files usage in the user process", "bytes"},
        {"user_job/peak_resident_anon", "Peak resident memory usage in the user process", "bytes"},
        {"user_job/max_memory", "Maximum amount of memory used by the user job during execution, excluding tmpfs", "bytes"},
        {"user_job/max_memory_including_tmpfs", "Peak combined user job memory and tmpfs usage, respecting include_memory_mapped_files", "bytes"},
        {"user_job/memory_reserve", "Amount of memory guaranteed to the user job at the time of start", "bytes"},
        {"user_job/memory_limit", "Memory limit from operation specification", "bytes"},
        {"user_job/cumulative_memory_mb_sec", "Integral of the memory used", "MB*sec"},
        {"user_job/cumulative_max_memory", "Maximum amount of memory used by the job multiplied by job length in seconds", "bytes * sec"},
        {"user_job/cumulative_memory_reserve", "Amount of memory guaranteed to the user job at the time of start multiplied by job length in seconds", "bytes * sec"},
        {"user_job/memory_reserve_factor_x10000", "Internal statistics", ""},
        {"user_job/woodpecker", "Not used", ""},

        // User Job TmpFS Volumes.
        {"user_job/tmpfs_usage", "Current (or final) tmpfs volumes usage", "bytes"},
        {"user_job/tmpfs_max_usage", "Peak tmpfs volumes usage during execution", "bytes"},
        {"user_job/tmpfs_limit", "Capacity of tmpfs volumes", "bytes"},

        // COMPAT(ignat): tmpfs_size and max_tmpfs_size are misleading names.
        {"user_job/tmpfs_size", "Current (or final) tmpfs volumes usage, same as tmpfs_usage", "bytes"},
        {"user_job/max_tmpfs_size", "Peak tmpfs volumes usage during execution, same as tmpfs_max_usage", "bytes"},

        {"user_job/tmpfs_volumes/*/usage", "Current (or final) tmpfs volume usage", "bytes"},
        {"user_job/tmpfs_volumes/*/max_usage", "Peak tmpfs volume usage during execution", "bytes"},
        {"user_job/tmpfs_volumes/*/limit", "Capacity of tmpfs volume", "bytes"},

        // COMPAT(ignat): size and max_size are misleading names.
        {"user_job/tmpfs_volumes/*/size", "Current (or final) tmpfs volume usage, same as usage", "bytes"},
        {"user_job/tmpfs_volumes/*/max_size", "Peak tmpfs volume usage during execution, same as max_usage", "bytes"},

        // User Job CPU.
        {"user_job/cpu/burst", "Burst CPU time of the job", "ms"},
        {"user_job/cpu/user", "User mode CPU time of the job", "ms"},
        {"user_job/cpu/system", "Kernel mode CPU time of the job", "ms"},
        {"user_job/cpu/wait", "Wait CPU time of the job", "ms"},
        {"user_job/cpu/throttled", "Throttled CPU time of the job", "ms"},
        {"user_job/cpu/cfs_throttled", "Throttled CPU time of the job computed in a completely fair scheduler way", "ms"},
        {"user_job/cpu/peak_thread_count", "Maximum number of threads used by the job", "pieces"},
        {"user_job/cpu/context_switches", "Number of context switches performed by the job", "pieces"},

        // User Job Disk I/O.
        {"user_job/block_io/bytes_written", "Bytes written by the job to the local block device", "bytes"},
        {"user_job/block_io/bytes_read", "Bytes read by the job from the local block device", "bytes"},
        {"user_job/block_io/io_read", "Number of reads from the local block device by the job", "pieces"},
        {"user_job/block_io/io_write", "Number of writes to the local block device by the job", "pieces"},
        {"user_job/block_io/io_total", "Number of input/output operations with the local block device by the job proxy process", "pieces"},

        // User Job Disk Usage.
        {"user_job/disk/usage", "Disk space usage by the job sandbox", "bytes"},
        {"user_job/disk/max_usage", "Maximum disk space used by the job sandbox", "bytes"},
        {"user_job/disk/limit", "Ordered limit on the size of the job sandbox", "bytes"},

        // User Job Pipe I/O.
        {"user_job/pipes/input/bytes", "Number of bytes transmitted via the stdin of the user process", "bytes"},
        {"user_job/pipes/input/idle_time", "Time during which the job proxy did not transfer data to the user's job in stdin because it was reading data", "ms"},
        {"user_job/pipes/input/busy_time", "Time during which the job proxy wrote data to the stdin of the user job", "ms"},

        {"user_job/pipes/output/*/bytes", "Number of bytes written by the user process to the corresponding descriptor", "bytes"},
        {"user_job/pipes/output/*/idle_time", "Time during which the job proxy process did not read from the stream corresponding to the k-th output table, because it was writing data already subtracted from there", "ms"},
        {"user_job/pipes/output/*/busy_time", "Time during which the job proxy process read from the stream corresponding to the k-th output table", "ms"},

        // User Job GPU.
        {"user_job/gpu/cumulative_utilization_gpu", "Net time during which GPU calculations were performed", "ms"},
        {"user_job/gpu/cumulative_utilization_memory", "Net time during which GPU memory accesses were performed", "ms"},
        {"user_job/gpu/cumulative_utilization_clocks_sm", "The time integral of GPU frequency relative to the maximum frequency", "ratio * ms"},
        {"user_job/gpu/cumulative_utilization_power", "Time integral of the effective power of GPU relative to the maximum power", "ratio * ms"},
        {"user_job/gpu/cumulative_load", "Time during which GPU load was non-zero", "ms"},
        {"user_job/gpu/cumulative_memory_mb_sec", "Integral of GPU memory usage", "sec * MB"},
        {"user_job/gpu/cumulative_power", "Integral of GPU power usage", "ms * power"},
        {"user_job/gpu/cumulative_sm_clocks", "Integral of GPU frequency usage", "ms * frequency"},
        {"user_job/gpu/cumulative_sm_utilization", "Integral of ratio of SMs that were occupied", "ms * frequency"},
        {"user_job/gpu/cumulative_sm_occupancy", "Integral of ratio of warps that were active relative to maximum SM capacity", "ms * frequency"},
        {"user_job/gpu/cumulative_tensor_activity", "Time during which GPU tensor (HMMA) pipe was active", "ms"},
        {"user_job/gpu/cumulative_dram_activity", "Time during which GPU memory interface was active sending or receiving data", "ms"},
        {"user_job/gpu/cumulative_slowdown/hw", "Time during which the GPU experienced hardware slowdown", "ms"},
        {"user_job/gpu/cumulative_slowdown/hw_power_brake", "Time during which the GPU experienced hardware power brake slowdown", "ms"},
        {"user_job/gpu/cumulative_slowdown/hw_thermal", "Time during which the GPU experienced hardware thermal slowdown", "ms"},
        {"user_job/gpu/cumulative_slowdown/sw_thermal", "Time during which the GPU experienced software thermal slowdown", "ms"},
        {"user_job/gpu/max_memory_used", "Maximum registered GPU memory usage", "bytes"},
        {"user_job/gpu/memory_total", "Total available GPU memory", "bytes"},
        {"user_job/gpu/max_stuck_duration", "Maximum duration the GPU execution was stuck", "ms"},
        {"user_job/gpu/rdma/tx_bytes", "Total outbound traffic sent via the RDMA interface", "bytes"},
        {"user_job/gpu/rdma/rx_bytes", "Total inbound traffic received via the RDMA interface", "bytes"},
        {"user_job/gpu/nvlink/tx_bytes", "Total outbound traffic sent via the NVLink interface", "bytes"},
        {"user_job/gpu/nvlink/rx_bytes", "Total inbound traffic received via the NVLink interface", "bytes"},
        {"user_job/gpu/pcie/tx_bytes", "Total outbound traffic sent via the PCIe interface", "bytes"},
        {"user_job/gpu/pcie/rx_bytes", "Total inbound traffic received via the PCIe interface", "bytes"},

        // User Job Misc.
        {"user_job/profiler_failure_count", "Number of job profiler failures", "pieces"},

        // Codec Timing.
        {"codec/cpu/decode/*", "Time spent on decompressing data", "ms"},
        {"codec/cpu/encode/*/*", "Time spent on compressing data", "ms"},

        // Chunk Reader.
        {"chunk_reader_statistics/block_count", "Count of chunk blocks", "pieces"},
        {"chunk_reader_statistics/prefetched_block_count", "Count of prefetched chunk blocks", "pieces"},
        {"chunk_reader_statistics/data_bytes_read_from_disk", "Amount of chunk data read from disk", "bytes"},
        {"chunk_reader_statistics/data_blocks_read_from_disk", "Number of data block read from disk", "pieces"},
        {"chunk_reader_statistics/wasted_data_bytes_read_from_disk", "Amount of wasted data read from disk", "bytes"},
        {"chunk_reader_statistics/wasted_data_blocks_read_from_disk", "Number of wasted blocks read from disk", "pieces"},
        {"chunk_reader_statistics/data_bytes_read_from_cache", "Amount of chunk data read from cache", "bytes"},
        {"chunk_reader_statistics/data_bytes_transmitted", "Amount of chunk data transmitted over the network", "bytes"},
        {"chunk_reader_statistics/data_io_requests", "Number of chunk data disk requests", "pieces"},
        {"chunk_reader_statistics/meta_bytes_read_from_disk", "Amount of chunk metadata read from disk", "bytes"},
        {"chunk_reader_statistics/meta_bytes_transmitted", "Amount of chunk metadata transmitted over the network", "bytes"},
        {"chunk_reader_statistics/meta_io_requests", "Number of chunk metadata disk requests", "pieces"},
        {"chunk_reader_statistics/wait_time", "Passive chunk reading duration, e.g. awaiting raw data from other nodes", "ms"},
        {"chunk_reader_statistics/read_time", "Active chunk reading duration, e.g. parsing rows from the raw data", "ms"},
        {"chunk_reader_statistics/idle_time", "Read data processing duration, during which the chunk reader is idle", "ms"},

        {"chunk_reader_statistics/session_count", "Total number of read sessions", "pieces"},
        {"chunk_reader_statistics/retry_count", "Total number of chunk reader retries", "pieces"},
        {"chunk_reader_statistics/pass_count", "Total number of chunk reader passes", "pieces"},

        // Chunk Writer.
        {"chunk_writer_statistics/*/data_blocks_written_to_disk", "Number of data blocks written to disk", "pieces"},
        {"chunk_writer_statistics/*/data_bytes_written_to_disk", "Amount of chunk data written to disk", "bytes"},
        {"chunk_writer_statistics/*/data_io_sync_requests", "Number of requests to flush chunk data from kernel buffers to disk", "pieces"},
        {"chunk_writer_statistics/*/data_io_write_requests", "Number of write requests for chunk data", "pieces"},
        {"chunk_writer_statistics/*/meta_bytes_written_to_disk", "Amount of chunk metadata written to disk", "bytes"},
        {"chunk_writer_statistics/*/meta_io_sync_requests", "Number of requests to flush chunk metadata from kernel buffers to disk", "pieces"},
        {"chunk_writer_statistics/*/meta_io_write_requests", "Number of write requests for chunk metadata", "pieces"},
        {"chunk_writer_statistics/*/write_time", "Active chunk writing duration, e.g. writing rows to the storage node", "ms"},
        {"chunk_writer_statistics/*/wait_time", "Passive chunk writing duration, e.g. awaiting the writer to become ready", "ms"},
        {"chunk_writer_statistics/*/close_time", "Chunk writer closing duration", "ms"},
        {"chunk_writer_statistics/*/idle_time", "Duration when the chunk writer is idle and is waiting for new data to arrive", "ms"},
    };

    return statisticsHints;
}

} // anonymous namespace

////////////////////////////////////////////////////////////////////////////////

void BuildSupportedFeatures(TFluentMap fluent)
{
    const auto& descriptions = GetOperationStatisticsDescriptions();
    fluent
        .Item("operation_statistics_descriptions").DoMapFor(descriptions, [] (TFluentMap fluent, const TStatisticsDescription& description) {
            fluent.Item(description.Name).BeginMap()
                .Item("description").Value(description.Description)
                .Item("unit").Value(description.Unit)
            .EndMap();
        });
}

////////////////////////////////////////////////////////////////////////////////

std::string GuessGpuType(const std::string& treeId)
{
    constexpr auto GpuPrefix = TStringBuf("gpu_");
    if (treeId.starts_with(GpuPrefix)) {
        return treeId.substr(GpuPrefix.length());
    }
    return "unknown";
}

std::vector<std::pair<TInstant, TInstant>> SplitTimeIntervalByHours(TInstant startTime, TInstant finishTime)
{
    YT_VERIFY(startTime <= finishTime);

    std::vector<std::pair<TInstant, TInstant>> timeIntervals;
    {
        i64 startTimeHours = startTime.Seconds() / 3600;
        i64 finishTimeHours = finishTime.Seconds() / 3600;
        TInstant currentStartTime = startTime;
        while (startTimeHours < finishTimeHours) {
            ++startTimeHours;
            auto hourBound = TInstant::Hours(startTimeHours);
            YT_VERIFY(currentStartTime <= hourBound);
            timeIntervals.push_back(std::pair(currentStartTime, hourBound));
            currentStartTime = hourBound;
        }
        YT_VERIFY(currentStartTime <= finishTime);
        if (currentStartTime < finishTime) {
            timeIntervals.push_back(std::pair(currentStartTime, finishTime));
        }
    }
    return timeIntervals;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NScheduler
