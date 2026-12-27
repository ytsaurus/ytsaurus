#pragma once

#include <util/generic/hash_set.h>
#include <util/generic/strbuf.h>


namespace NYql {

inline constexpr TStringBuf YTFLOW_COMBINED_STATE_FIELD = "_ytflow_combined_state";

inline constexpr TStringBuf YTFLOW_SUBDIRECTORY = "yql_ytflow";
inline constexpr TStringBuf YTFLOW_TEMPORARY_SUBDIRECTORY = "yql_ytflow_tmp";

inline constexpr TStringBuf YT_CONSUMERS_SUBDIRECTORY = "consumers";

inline constexpr TStringBuf DEFAULT_YT_CONSUMER_NAME = "default_consumer";

inline constexpr TStringBuf SHUFFLE_BY_MESSAGE_ID_SETTING = "shuffle_by_message_id";
// Opts in when the transform can run per source input without grouping.
inline constexpr TStringBuf ALLOW_SOURCE_MAP_FUSE_SETTING = "allow_source_map_fuse";
inline constexpr TStringBuf EXTEND_SETTING = "extend";
inline constexpr TStringBuf HAS_PERSISTENT_SINK_SETTING = "has_persistent_sink";
inline constexpr TStringBuf TAKE_SETTING = "take";

// For testing purposes only
inline constexpr TStringBuf SYNTHETIC_SETTING = "synthetic_setting";

inline const THashSet<TStringBuf> SOURCE_MAP_FUSION_COMPATIBLE_SETTINGS = {
    HAS_PERSISTENT_SINK_SETTING,
};

} // namespace NYql
