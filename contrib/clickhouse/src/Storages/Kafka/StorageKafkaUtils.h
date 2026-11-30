#pragma once

#include <chrono>
#include <sstream>
#include <Core/Names.h>
#include <Core/StreamingHandleErrorMode.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <base/types.h>
#include <cppkafka/configuration.h>
#include <cppkafka/cppkafka.h>
#include <cppkafka/topic_partition.h>
#include <fmt/format.h>
#include <librdkafka/rdkafka.h>
#include <Common/SettingsChanges.h>

namespace DBPoco
{
namespace Util
{
    class AbstractConfiguration;
}
}

namespace DB
{

class VirtualColumnsDescription;
struct KafkaSettings;

namespace StorageKafkaUtils
{
Names parseTopics(String topic_list);
String getDefaultClientId(const StorageID & table_id);

using ErrorHandler = std::function<void(const cppkafka::Error &)>;

void consumerGracefulStop(
    cppkafka::Consumer & consumer,
    std::chrono::milliseconds drain_timeout,
    const LoggerPtr & log,
    ErrorHandler error_handler = [](const cppkafka::Error & /*err*/) {});

void drainConsumer(
    cppkafka::Consumer & consumer,
    std::chrono::milliseconds drain_timeout,
    const LoggerPtr & log,
    ErrorHandler error_handler = [](const cppkafka::Error & /*err*/) {});

using Messages = std::vector<cppkafka::Message>;
size_t eraseMessageErrors(Messages & messages, const LoggerPtr & log, ErrorHandler error_handler = [](const cppkafka::Error & /*err*/) {});

SettingsChanges createSettingsAdjustments(KafkaSettings & kafka_settings, const String & schema_name);

bool checkDependencies(const StorageID & table_id, const ContextPtr& context);

VirtualColumnsDescription createVirtuals(StreamingHandleErrorMode handle_error_mode);
}
}

template <>
struct fmt::formatter<cppkafka::TopicPartition> : fmt::formatter<std::string_view>
{
    auto format(const cppkafka::TopicPartition & partition, auto & context)
    {
        std::ostringstream stream;
        stream << partition;
        return fmt::formatter<std::string_view>::format(stream.str(), context);
    }
};

template <>
struct fmt::formatter<cppkafka::Error> : fmt::formatter<std::string_view>
{
    auto format(const cppkafka::Error & error, auto & context)
    {
        return fmt::formatter<std::string_view>::format(error.to_string(), context);
    }
};
