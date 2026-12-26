#include "source_spec.h"

#include <util/generic/hash_set.h>

#include <yt/yt/flow/library/cpp/common/yt_path_option.h>

#include <yt/yt/library/re2/re2.h>

#include <library/cpp/timezone_conversion/civil.h>

namespace NYT::NFlow::NStaticTableConnector {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

void TTableTimestampLocatorSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("attribute", &TThis::Attribute);
    registrar.Parameter("format", &TThis::Format)
        .Default(ETimestampFormat::Iso8601);
    registrar.Parameter("timezone", &TThis::Timezone)
        .Default();

    registrar.Postprocessor([] (TThis* spec) {
        if (!spec->Timezone) {
            return;
        }

        THROW_ERROR_EXCEPTION_UNLESS(
            spec->Format == ETimestampFormat::Iso8601,
            "Parameter %Qv can only be used with %Qv timestamp format",
            "timezone",
            FormatEnum(ETimestampFormat::Iso8601));
        NDatetime::GetTimeZone(*spec->Timezone);
    });
}

////////////////////////////////////////////////////////////////////////////////

void TTableSourceParameters::Register(TRegistrar registrar)
{
    registrar.Parameter("tables", &TThis::Tables)
        .Default()
        .AddOption(EYTPathOwnership::ReadOnly);
    registrar.Parameter("tables_path", &TThis::TablesPath)
        .Default()
        .AddOption(EYTPathOwnership::ReadOnly);

    registrar.Parameter("table_name_filter", &TThis::TableNameFilter)
        .Default();

    registrar.Parameter("event_timestamp_locator", &TThis::EventTimestampLocator)
        .DefaultNew();
    registrar.Parameter("system_timestamp_locator", &TThis::SystemTimestampLocator)
        .DefaultNew();

    registrar.Parameter("planned_timestamp_override", &TThis::PlannedTimestampOverride)
        .Default(EPlannedTimestampOverride::Disabled);

    registrar.Parameter("table_meta_column", &TThis::TableMetaColumn)
        .Default();

    registrar.Parameter("ignore_symlinks", &TThis::IgnoreSymlinks)
        .Default(false);

    registrar.Parameter("skip_non_table_nodes", &TThis::SkipNonTableNodes)
        .Default(false);

    registrar.Parameter("idle_watermark_delay", &TThis::IdleWatermarkDelay)
        .Default(TDuration::Hours(1));

    registrar.Parameter("failover_delay", &TThis::FailoverDelay)
        .Default(TDuration::Minutes(5));

    registrar.Preprocessor([] (TThis* config) {
        config->EventTimestampLocator->Attribute = "key";
        config->SystemTimestampLocator->Attribute = "creation_time";
    });

    registrar.Postprocessor([] (TThis* spec) {
        if (spec->TableMetaColumn) {
            THROW_ERROR_EXCEPTION_IF(spec->TableMetaColumn->empty(), "Table metadata column name must not be empty");
            THROW_ERROR_EXCEPTION_IF(spec->TableMetaColumn == spec->WriteTimeColumn,
                "Table metadata and write time columns must have different names");
        }

        if (spec->Tables.has_value()) {
            THROW_ERROR_EXCEPTION_IF(spec->TablesPath.has_value(), "`TablesPath` cannot be set with `Tables`");
            for (const auto& table : *spec->Tables) {
                THROW_ERROR_EXCEPTION_UNLESS(table.GetCluster().has_value(), "Table %v in \"tables\" must have a cluster", table);
                THROW_ERROR_EXCEPTION_IF(table.HasNontrivialRanges(), "Table %v in \"tables\" must not have ranges", table);
            }
        } else {
            THROW_ERROR_EXCEPTION_UNLESS(spec->TablesPath.has_value(), "`TablesPath` or `Tables` must be set");

            THROW_ERROR_EXCEPTION_IF(spec->TablesPath->GetPath().empty(), "\"tables_path\" %v must not be empty", spec->TablesPath);
            THROW_ERROR_EXCEPTION_IF(spec->TablesPath->HasNontrivialRanges(), "\"tables_path\" %v must not have ranges", spec->TablesPath);

            const bool hasCluster = spec->TablesPath->GetCluster().has_value();
            const auto clusters = spec->TablesPath->GetClusters();
            THROW_ERROR_EXCEPTION_IF(hasCluster && clusters.has_value(),
                "\"tables_path\" %v must specify either \"cluster\" or \"clusters\", not both",
                spec->TablesPath);
            THROW_ERROR_EXCEPTION_UNLESS(hasCluster || clusters.has_value(),
                "\"tables_path\" %v must have \"cluster\" or \"clusters\"",
                spec->TablesPath);
            if (clusters.has_value()) {
                THROW_ERROR_EXCEPTION_IF(clusters->empty(),
                    "\"clusters\" of \"tables_path\" %v must not be empty",
                    spec->TablesPath);
                THashSet<std::string> seen;
                for (const auto& cluster : *clusters) {
                    THROW_ERROR_EXCEPTION_UNLESS(seen.insert(cluster).second,
                        "\"clusters\" of \"tables_path\" contains duplicate cluster %Qv",
                        cluster);
                }
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicTableSourceParameters::Register(TRegistrar registrar)
{
    registrar.Parameter("catchup_speedup_multiplier", &TThis::CatchupSpeedupMultiplier)
        .Default(1.5)
        .GreaterThanOrEqual(1.0);

    registrar.Parameter("desired_table_process_time", &TThis::DesiredTableProcessTime)
        .Default(TDuration::Hours(1));

    registrar.Parameter("max_rows_per_second", &TThis::MaxRowsPerSecond)
        .Default(1e12)
        .GreaterThan(0);
    registrar.Parameter("max_bytes_per_second", &TThis::MaxBytesPerSecond)
        .Default(1e12)
        .GreaterThan(0);

    registrar.Parameter("min_event_timestamp", &TThis::MinEventTimestamp)
        .Default();

    registrar.Parameter("max_event_timestamp", &TThis::MaxEventTimestamp)
        .Default();

    registrar.Parameter("restart_instant", &TThis::RestartInstant)
        .Default(TInstant::Zero());

    registrar.Parameter("allow_v1_migration", &TThis::LegacyAllowV1Migration)
        .Default(true);

    registrar.Parameter("max_partition_count", &TThis::MaxPartitionCount)
        .Default(TSize::FromString("10K"))
        .GreaterThan(TSize(0));
    registrar.Parameter("throttler_period", &TThis::ThrottlerPeriod)
        .Default(TDuration::Seconds(10));

    registrar.Parameter("desired_partition_process_time", &TThis::DesiredPartitionProcessTime)
        .Default(TDuration::Minutes(10));
    registrar.Parameter("desired_partition_rows_per_second", &TThis::DesiredPartitionRowsPerSecond)
        .Default(1e3);
    registrar.Parameter("desired_partition_bytes_per_second", &TThis::DesiredPartitionBytesPerSecond)
        .Default(1e6);

    registrar.Parameter("read_timeout", &TThis::ReadTimeout)
        .Default(TDuration::Minutes(5));

    // COMPAT(mikari): accept old dynamic specs during strict validation.
    registrar.Postprocessor([] (TThis* spec) {
        if (auto unrecognized = spec->GetLocalUnrecognized()) {
            unrecognized->RemoveChild("catchup_lag_threshold");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicTableSourcePartitionSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("table", &TThis::Table)
        .Default();

    registrar.Parameter("event_timestamp", &TThis::EventTimestamp)
        .Default();
    registrar.Parameter("system_timestamp", &TThis::SystemTimestamp)
        .Default();

    registrar.Parameter("planned_timestamp", &TThis::PlannedTimestamp)
        .Default();
    registrar.Parameter("planned_read_duration", &TThis::PlannedReadDuration)
        .Default();

    registrar.Parameter("rows_per_second", &TThis::RowsPerSecond)
        .Default(1.0);

    registrar.Postprocessor([] (TThis* spec) {
        THROW_ERROR_EXCEPTION_UNLESS(spec->Table.GetCluster().has_value(), "Table %v must have a cluster", spec->Table);
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NStaticTableConnector
