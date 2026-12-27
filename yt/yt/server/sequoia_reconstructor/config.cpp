#include "config.h"

#include <yt/yt/core/ytree/node.h>

#include <algorithm>
#include <iterator>

namespace NYT::NSequoiaReconstructor {

////////////////////////////////////////////////////////////////////////////////

void TFileOutputConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("file_name", &TThis::FileName);

    registrar.Parameter("text_yson_output_format", &TThis::TextYsonOutputFormat)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TCellReplayState::Register(TRegistrar registrar)
{
    registrar.Parameter("segment_id", &TThis::SegmentId)
        .GreaterThanOrEqual(0);
    registrar.Parameter("sequence_number", &TThis::SequenceNumber)
        .GreaterThanOrEqual(0);
}

////////////////////////////////////////////////////////////////////////////////

void TSingleCellSequoiaReconstructorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("master_config_path", &TThis::MasterConfigPath);

    registrar.Parameter("snapshot_path", &TThis::SnapshotPath);
    registrar.Parameter("changelog_paths", &TThis::ChangelogPaths)
        .Default();
    registrar.Parameter("consistent_state", &TThis::ConsistentState)
        .Default();

    registrar.Parameter("tables_output", &TThis::TablesOutput)
        .NonEmpty();

    registrar.Postprocessor([] (TThis* config) {
        if (config->TablesOutput.contains(EOutputTableType::PathToNodeChanges)) {
            THROW_ERROR_EXCEPTION("path_to_node_changes is not supported for single cell sequoia reconstructor");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TCellConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cell_tag", &TThis::CellTag);
    registrar.Parameter("config_ypath", &TThis::ConfigYPath);
    registrar.Parameter("snapshot_ypath", &TThis::SnapshotYPath);
    registrar.Parameter("changelog_ypaths", &TThis::ChangelogYPaths)
        .Default();
    registrar.Parameter("consistent_state", &TThis::ConsistentState)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TJobConfig::Register(TRegistrar registrar)
{
    registrar.UnrecognizedStrategy(NYTree::EUnrecognizedStrategy::Throw);
    registrar.Parameter("job_count", &TThis::JobCount)
        .Default(10)
        .GreaterThan(0);
    registrar.Parameter("cpu_limit", &TThis::CpuLimit)
        .Default(1.0)
        .GreaterThan(0);
    registrar.Parameter("time_limit", &TThis::TimeLimit)
        .Default(TDuration::Minutes(90));
    registrar.Parameter("memory_limit", &TThis::MemoryLimit)
        .Default(3_GB)
        .GreaterThan(0);
    registrar.Parameter("disk_request", &TThis::DiskRequest)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TMulticellMapReduceSequoiaReconstructorConfig::Register(TRegistrar registrar)
{
    registrar.UnrecognizedStrategy(NYTree::EUnrecognizedStrategy::Throw);
    registrar.Parameter("cluster_name", &TThis::ClusterName);
    registrar.Parameter("pool", &TThis::Pool)
        .Default();
    registrar.Parameter("job_binary_ypath", &TThis::JobBinaryYPath)
        .Default();

    registrar.Parameter("cells", &TThis::Cells)
        .NonEmpty();

    registrar.Parameter("workdir_ypath", &TThis::WorkdirYPath);
    registrar.Parameter("table_paths", &TThis::TablePaths)
        .NonEmpty();

    registrar.Parameter("require_unique_keys", &TThis::RequireUniqueKeys)
        .Default(true);

    registrar.Parameter("mapper", &TThis::Mapper)
        .DefaultNew();
    registrar.Parameter("max_failed_job_count", &TThis::MaxFailedJobCount)
        .Default(1);

    registrar.Postprocessor([] (TThis* config) {
        const auto deltaCount = std::ranges::count_if(QueueDeltaTables, [&] (const auto& entry) {
            return config->TablePaths.contains(entry.Output);
        });
        if (deltaCount != 0 && deltaCount != std::ssize(QueueDeltaTables)) {
            THROW_ERROR_EXCEPTION("All Ground queue delta tables must be configured together in table_paths");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TYtMapJobConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("master_config_file", &TThis::MasterConfigFile);
    registrar.Parameter("snapshot_file", &TThis::SnapshotFile);
    registrar.Parameter("changelog_files", &TThis::ChangelogFiles)
        .Default();
    registrar.Parameter("consistent_state", &TThis::ConsistentState)
        .Default();

    registrar.Parameter("job_count", &TThis::JobCount);
    registrar.Parameter("job_index", &TThis::JobIndex)
        .GreaterThanOrEqual(0);

    registrar.Parameter("table_indexes", &TThis::TableIndexes)
        .NonEmpty();

    registrar.Postprocessor([] (TThis* config) {
        if (config->JobIndex >= config->JobCount) {
            THROW_ERROR_EXCEPTION("Job index %v must be less than job count %v",
                config->JobIndex,
                config->JobCount);
        }

        if (config->TableIndexes.contains(EOutputTableType::PathForks)) {
            THROW_ERROR_EXCEPTION("path_forks should not be created in map operation");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSequoiaReconstructor
