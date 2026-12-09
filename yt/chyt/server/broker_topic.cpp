#include "broker_topic.h"

#include "config.h"
#include "host.h"
#include "query_context.h"
#include "yt_database_base.h"

#include <yt/yt/core/concurrency/delayed_executor.h>

#include <yt/yt/core/misc/error.h>

#include <yt/yt/core/profiling/timing.h>

#include <Columns/IColumn.h>

#include <Core/Block.h>
#include <Core/Settings.h>

#include <DBPoco/Util/AbstractConfiguration.h>

#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>

#include <Common/NamedCollections/NamedCollections.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>

#include <Processors/ISource.h>

#include <QueryPipeline/Pipe.h>

#include <Storages/IStorage.h>
#include <Storages/StorageFactory.h>

#include <Storages/Kafka/KafkaSettings.h>

#include <cppkafka/consumer.h>
#include <cppkafka/message.h>
#include <cppkafka/metadata.h>
#include <cppkafka/queue.h>
#include <cppkafka/topic.h>

#include <util/string/ascii.h>
#include <util/string/strip.h>

#include <util/system/env.h>

#include <algorithm>
#include <chrono>
#include <iterator>
#include <limits>
#include <string_view>

namespace DB::Setting {

extern const SettingsUInt64 preferred_block_size_bytes;

} // namespace DB::Setting

namespace DB::KafkaSetting {

extern const KafkaSettingsString kafka_broker_list;
extern const KafkaSettingsString kafka_group_name;
extern const KafkaSettingsMilliseconds kafka_poll_timeout_ms;
extern const KafkaSettingsString kafka_topic_list;

} // namespace DB::KafkaSetting

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

namespace {

struct TBrokerTopicConfiguration
{
    DB::NamedCollectionPtr Collection;
    std::string Brokers;
    std::string Topic;
    std::string GroupName;
    std::string SecurityProtocol;
    std::string PasswordEnvironmentVariable;
    std::optional<TDuration> PollTimeout;
};

bool UsesSasl(std::string_view securityProtocol)
{
    return securityProtocol == "SASL_SSL" || securityProtocol == "SASL_PLAINTEXT";
}

TBrokerTopicConfiguration GetBrokerTopicConfigurationOrThrow(const DB::ContextPtr& context, const std::string& collectionName)
{
    auto& collections = DB::NamedCollectionFactory::instance();
    collections.loadIfNot();
    auto collection = collections.tryGet(collectionName);
    THROW_ERROR_EXCEPTION_IF(!collection || collection->getSourceId() != DB::NamedCollection::SourceId::CONFIG,
        "BrokerTopic requires a server-configured named collection %Qv",
        collectionName);

    DB::KafkaSettings settings;
    settings.loadFromNamedCollection(collection->duplicate());
    auto topic = StripString(settings[DB::KafkaSetting::kafka_topic_list].value);
    THROW_ERROR_EXCEPTION_IF(topic.empty() || topic.find(',') != std::string::npos,
        "Broker named collection %Qv must specify exactly one Kafka topic",
        collectionName);
    const auto& brokers = settings[DB::KafkaSetting::kafka_broker_list].value;
    THROW_ERROR_EXCEPTION_IF(brokers.empty(),
        "Broker named collection %Qv requires kafka_broker_list",
        collectionName);

    auto securityProtocol = collection->getOrDefault<std::string>("kafka.security_protocol", "PLAINTEXT");
    std::ranges::transform(securityProtocol, securityProtocol.begin(), [] (char ch) {
        return AsciiToUpper(ch);
    });

    std::string passwordEnvironmentVariable;
    if (UsesSasl(securityProtocol)) {
        // Read the from_env directive from server config since named collections only copy values.
        passwordEnvironmentVariable = context->getConfigRef().getString(
            Format("named_collections.%v.kafka.sasl_password[@from_env]", collectionName),
            "");
        THROW_ERROR_EXCEPTION_IF(
            collection->getOrDefault<std::string>("kafka.sasl_username", "").empty() ||
            (passwordEnvironmentVariable.empty() &&
                collection->getOrDefault<std::string>("kafka.sasl_password", "").empty()),
            "Broker named collection %Qv requires a SASL username and password",
            collectionName);
    }

    const auto& groupName = settings[DB::KafkaSetting::kafka_group_name].value;
    const auto& pollTimeout = settings[DB::KafkaSetting::kafka_poll_timeout_ms];
    return {
        .Collection = std::move(collection),
        .Brokers = brokers,
        .Topic = std::move(topic),
        .GroupName = groupName.empty() ? "chyt-broker" : groupName,
        .SecurityProtocol = std::move(securityProtocol),
        .PasswordEnvironmentVariable = std::move(passwordEnvironmentVariable),
        .PollTimeout = pollTimeout.changed
            ? std::optional(TDuration::MilliSeconds(pollTimeout.totalMilliseconds()))
            : std::nullopt,
    };
}

std::shared_ptr<cppkafka::Consumer> CreateBrokerConsumer(const TBrokerTopicConfiguration& topic)
{
    cppkafka::Configuration settings{
        {"bootstrap.servers", topic.Brokers},
        {"security.protocol", topic.SecurityProtocol},
        {"client.id", "chyt-broker"},
        {"group.id", topic.GroupName},
        {"check.crcs", false},
        {"enable.auto.commit", false},
        {"enable.auto.offset.store", false},
        {"enable.partition.eof", true},
        {"auto.offset.reset", "error"},
        {"allow.auto.create.topics", false},
    };
    if (topic.SecurityProtocol == "SSL" || topic.SecurityProtocol == "SASL_SSL") {
        auto sslCaLocation = topic.Collection->getOrDefault<std::string>("kafka.ssl_ca_location", "");
        if (!sslCaLocation.empty()) {
            settings.set("ssl.ca.location", sslCaLocation);
        }
    }
    if (UsesSasl(topic.SecurityProtocol)) {
        auto password = topic.PasswordEnvironmentVariable.empty()
            ? topic.Collection->get<std::string>("kafka.sasl_password")
            : std::string(GetEnv(TString(topic.PasswordEnvironmentVariable)));
        THROW_ERROR_EXCEPTION_IF(password.empty(),
            "Broker credential environment variable %Qv is empty",
            topic.PasswordEnvironmentVariable);
        settings.set("sasl.mechanisms", topic.Collection->getAnyOrDefault<std::string>(
            {"kafka.sasl_mechanisms", "kafka.sasl_mechanism"},
            "PLAIN"));
        settings.set("sasl.username", topic.Collection->get<std::string>("kafka.sasl_username"));
        settings.set("sasl.password", password);
    }
    auto consumer = std::make_shared<cppkafka::Consumer>(std::move(settings));
    // Manual partition assignment only needs cppkafka's explicit close.
    consumer->set_destroy_flags(RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
    return consumer;
}

std::chrono::milliseconds ToKafkaTimeout(TDuration timeout)
{
    return std::chrono::milliseconds(std::clamp<ui64>(
        timeout.MilliSeconds(),
        /*lo*/ 1,
        std::numeric_limits<int>::max()));
}

void ValidateBrokerError(cppkafka::Error error, const std::string& topic)
{
    THROW_ERROR_EXCEPTION_IF(error,
        "Broker request for topic %Qv failed",
        topic)
        .With("kafka_error", error.to_string());
}

struct TBrokerReadRange
{
    int PartitionIndex = 0;
    i64 StartOffset = 0;
    i64 EndOffset = 0;
};

std::vector<TBrokerReadRange> GetBrokerSnapshot(
    cppkafka::Consumer& consumer,
    const std::string& topicName,
    TDuration metadataRequestTimeout)
{
    auto timeout = ToKafkaTimeout(metadataRequestTimeout);
    auto topic = consumer.get_topic(topicName);
    auto metadata = consumer.get_metadata(topic, timeout);
    ValidateBrokerError(metadata.get_error(), topicName);

    NProfiling::TWallTimer timer;
    std::vector<TBrokerReadRange> result;
    for (const auto& partition : metadata.get_partitions()) {
        THROW_ERROR_EXCEPTION_IF(timer.GetElapsedTime() >= metadataRequestTimeout,
            "Timed out fetching offsets for broker topic %Qv",
            topicName);
        ValidateBrokerError(partition.get_error(), topicName);
        auto partitionIndex = static_cast<int>(partition.get_id());
        auto [first, end] = consumer.query_offsets({topicName, partitionIndex}, timeout);
        result.push_back({
            .PartitionIndex = partitionIndex,
            .StartOffset = first,
            .EndOffset = end,
        });
    }
    std::ranges::sort(result, {}, &TBrokerReadRange::PartitionIndex);
    return result;
}

std::string GetBrokerPayloadCodec(const cppkafka::Message& message)
{
    for (const auto& header : message.get_header_list()) {
        if (header.get_name() == "__codec" && header.get_value()) {
            return header.get_value();
        }
    }
    return "RAW";
}

class TBrokerSource
    : public DB::ISource
{
public:
    TBrokerSource(
        DB::Block header,
        std::string topic,
        TBrokerReaderConfigPtr config,
        TDuration pollTimeout,
        std::vector<TBrokerReadRange> ranges,
        std::shared_ptr<cppkafka::Consumer> consumer,
        size_t maxBlockSize,
        size_t preferredBlockSizeBytes)
        : DB::ISource(std::move(header))
        , Topic_(std::move(topic))
        , Config_(std::move(config))
        , PollTimeout_(pollTimeout)
        , Ranges_(std::move(ranges))
        , MaxBlockSize_(std::clamp<size_t>(maxBlockSize, /*lo*/ 1, std::numeric_limits<i64>::max()))
        , PreferredBlockSizeBytes_(std::min<size_t>(preferredBlockSizeBytes, std::numeric_limits<i64>::max()))
        , Consumer_(std::move(consumer))
    { }

    std::string getName() const override
    {
        return "BrokerTopicSource";
    }

private:
    const std::string Topic_;
    const TBrokerReaderConfigPtr Config_;
    const TDuration PollTimeout_;
    const std::vector<TBrokerReadRange> Ranges_;
    const i64 MaxBlockSize_;
    const i64 PreferredBlockSizeBytes_;
    const std::shared_ptr<cppkafka::Consumer> Consumer_;

    std::optional<cppkafka::Queue> PartitionQueue_;
    std::vector<cppkafka::Message> BufferedMessages_;
    ssize_t BufferedMessageIndex_ = 0;
    ssize_t RangeIndex_ = 0;
    std::optional<i64> NextOffset_;

    void AssignPartition(const TBrokerReadRange& range)
    {
        cppkafka::TopicPartition partition(Topic_, range.PartitionIndex, range.StartOffset);
        auto [first, end] = Consumer_->query_offsets(partition, ToKafkaTimeout(Config_->MetadataRequestTimeout));
        THROW_ERROR_EXCEPTION_IF(first > range.StartOffset || end < range.EndOffset,
            "Broker offsets are unavailable for topic %Qv",
            Topic_)
            .With("partition", range.PartitionIndex)
            .With("requested_offsets", std::pair(range.StartOffset, range.EndOffset))
            .With("available_offsets", std::pair(first, end));
        BufferedMessages_.clear();
        BufferedMessageIndex_ = 0;
        PartitionQueue_.reset();
        Consumer_->assign({partition});
        PartitionQueue_.emplace(Consumer_->get_partition_queue(partition));
        NextOffset_ = range.StartOffset;
    }

    cppkafka::Message PollMessage(i64 batchLimit)
    {
        if (BufferedMessageIndex_ < std::ssize(BufferedMessages_)) {
            return std::move(BufferedMessages_[BufferedMessageIndex_++]);
        }

        auto timeout = ToKafkaTimeout(PollTimeout_);
        cppkafka::Message message;
        for (int retriesLeft = Config_->PollRetryCount; !isCancelled(); --retriesLeft) {
            message = PartitionQueue_->consume(timeout);
            if (message || retriesLeft == 0 || isCancelled()) {
                break;
            }
            if (Config_->PollRetryBackoff > TDuration::Zero()) {
                NConcurrency::TDelayedExecutor::WaitForDuration(Config_->PollRetryBackoff);
            }
        }

        if (message && batchLimit > 1) {
            BufferedMessages_ = PartitionQueue_->consume_batch(batchLimit - 1, std::chrono::milliseconds::zero());
            BufferedMessageIndex_ = 0;
        }
        return message;
    }

    DB::Chunk generate() override
    {
        const auto& header = getPort().getHeader();
        auto columns = header.cloneEmptyColumns();
        i64 rowCount = 0;
        i64 byteCount = 0;
        while (rowCount < MaxBlockSize_ &&
            (PreferredBlockSizeBytes_ == 0 || byteCount < PreferredBlockSizeBytes_) &&
            RangeIndex_ < std::ssize(Ranges_) &&
            !isCancelled())
        {
            const auto& range = Ranges_[RangeIndex_];
            if (!NextOffset_) {
                if (range.StartOffset == range.EndOffset) {
                    ++RangeIndex_;
                    continue;
                }
                AssignPartition(range);
            }

            auto message = PollMessage(std::min(Config_->MaxPollBatchSize, range.EndOffset - *NextOffset_));
            if (isCancelled()) {
                break;
            }
            THROW_ERROR_EXCEPTION_IF(!message,
                "Timed out reading broker topic %Qv",
                Topic_)
                .With("partition", range.PartitionIndex)
                .With("offset", NextOffset_);
            const bool atEnd = message.is_eof();
            if (!atEnd) {
                ValidateBrokerError(message.get_error(), Topic_);
            }
            auto offset = message.get_offset();
            if (atEnd || offset >= range.EndOffset) {
                ++RangeIndex_;
                NextOffset_.reset();
                continue;
            }
            const auto& payload = message.get_payload();
            const auto& key = message.get_key();
            for (ssize_t index = 0; index < std::ssize(columns); ++index) {
                const auto& name = header.getByPosition(index).name;
                if (name == "payload") {
                    columns[index]->insert(payload ? static_cast<std::string>(payload) : std::string{});
                } else if (name == "_partition") {
                    columns[index]->insert(static_cast<i64>(range.PartitionIndex));
                } else if (name == "_offset") {
                    columns[index]->insert(offset);
                } else if (name == "_key") {
                    if (key.get_data()) {
                        columns[index]->insert(static_cast<std::string>(key));
                    } else {
                        columns[index]->insertDefault();
                    }
                } else if (name == "_codec") {
                    columns[index]->insert(GetBrokerPayloadCodec(message));
                }
            }
            ++rowCount;
            byteCount += static_cast<i64>(payload.get_size()) + static_cast<i64>(key.get_size());
            if (offset + 1 == range.EndOffset) {
                ++RangeIndex_;
                NextOffset_.reset();
            } else {
                NextOffset_ = offset + 1;
            }
        }

        if (rowCount == 0) {
            return {};
        }
        return DB::Chunk(std::move(columns), rowCount);
    }
};

const DB::ColumnsDescription& GetRawBrokerColumns()
{
    static const auto RawColumns = DB::ColumnsDescription({
        {"payload", std::make_shared<DB::DataTypeString>()},
        {"_partition", std::make_shared<DB::DataTypeInt32>()},
        {"_offset", std::make_shared<DB::DataTypeInt64>()},
        {"_key", std::make_shared<DB::DataTypeNullable>(std::make_shared<DB::DataTypeString>())},
        {"_codec", std::make_shared<DB::DataTypeString>()},
    });
    return RawColumns;
}

void ValidateRawBrokerColumns(const DB::ColumnsDescription& columns)
{
    const auto& rawColumns = GetRawBrokerColumns();
    const auto physicalColumns = columns.getAllPhysical();
    THROW_ERROR_EXCEPTION_IF(physicalColumns.empty(),
        "Broker table requires at least one physical column");
    for (const auto& column : physicalColumns) {
        THROW_ERROR_EXCEPTION_IF(!rawColumns.has(column.name),
            "Unknown raw broker column %Qv",
            column.name);
        const auto& expectedType = rawColumns.get(column.name).type;
        THROW_ERROR_EXCEPTION_IF(!column.type->equals(*expectedType),
            "Broker column %Qv must have type %Qv",
            column.name,
            expectedType->getName());
    }
}

class TStorageBrokerTopic
    : public DB::IStorage
{
public:
    TStorageBrokerTopic(
        DB::StorageID tableId,
        TErrorOr<TBrokerTopicConfiguration> topic,
        DB::ColumnsDescription columns)
        : DB::IStorage(std::move(tableId))
        , Topic_(std::move(topic))
    {
        DB::VirtualColumnsDescription virtualColumns;
        for (const auto& column : GetRawBrokerColumns().getAllPhysical()) {
            if (!columns.has(column.name)) {
                virtualColumns.addEphemeral(column.name, column.type, /*comment*/ "");
            }
        }
        setVirtuals(std::move(virtualColumns));

        DB::StorageInMemoryMetadata metadata;
        metadata.setColumns(std::move(columns));
        setInMemoryMetadata(metadata);
    }

    std::string getName() const override
    {
        return BrokerTopicEngineName;
    }

    DB::Pipe read(
        const DB::Names& columnNames,
        const DB::StorageSnapshotPtr& snapshot,
        DB::SelectQueryInfo& /*queryInfo*/,
        DB::ContextPtr context,
        DB::QueryProcessingStage::Enum /*processedStage*/,
        size_t maxBlockSize,
        size_t /*numStreams*/) override
    {
        const auto& topic = Topic_.ValueOrThrow();
        snapshot->check(columnNames);
        auto consumer = CreateBrokerConsumer(topic);
        const auto& config = GetQueryContext(context)->Host->GetConfig()->BrokerReader;
        auto ranges = GetBrokerSnapshot(*consumer, topic.Topic, config->MetadataRequestTimeout);
        return DB::Pipe(std::make_shared<TBrokerSource>(
            snapshot->getSampleBlockForColumns(columnNames),
            topic.Topic,
            config,
            topic.PollTimeout.value_or(config->PollTimeout),
            std::move(ranges),
            std::move(consumer),
            maxBlockSize,
            context->getSettingsRef()[DB::Setting::preferred_block_size_bytes]));
    }

private:
    const TErrorOr<TBrokerTopicConfiguration> Topic_;
};

const std::string& GetBrokerTableCollectionName(const DB::ASTCreateQuery& createQuery)
{
    const auto* engine = createQuery.storage ? createQuery.storage->engine : nullptr;
    THROW_ERROR_EXCEPTION_IF(!engine || engine->name != BrokerTopicEngineName,
        "Persisted broker table requires engine %Qv",
        BrokerTopicEngineName);
    THROW_ERROR_EXCEPTION_IF(!engine->arguments || engine->arguments->children.size() != 1,
        "Broker topic engine requires exactly one named collection");
    const auto& argument = engine->arguments->children[0];
    if (const auto* identifier = argument->as<DB::ASTIdentifier>()) {
        return identifier->name();
    }
    const auto* literal = argument->as<DB::ASTLiteral>();
    THROW_ERROR_EXCEPTION_IF(!literal || literal->value.getType() != DB::Field::Types::String,
        "Broker named collection must be an identifier or a string literal");
    return literal->value.safeGet<std::string>();
}

} // namespace

DB::StoragePtr CreateStorageBrokerTable(
    const DB::StorageID& storageId,
    const DB::ASTCreateQuery& createQuery,
    DB::ContextPtr context)
{
    DB::ColumnsDescription columns;
    TErrorOr<TBrokerTopicConfiguration> topic;
    try {
        THROW_ERROR_EXCEPTION_IF(!createQuery.columns_list || !createQuery.columns_list->columns,
            "Persisted broker table %Qv has no column declarations",
            storageId.getFullTableName());
        columns = DB::InterpreterCreateQuery::getColumnsDescription(
            *createQuery.columns_list->columns,
            context,
            DB::LoadingStrictnessLevel::ATTACH);
        ValidateRawBrokerColumns(columns);
        const auto& collectionName = GetBrokerTableCollectionName(createQuery);
        THROW_ERROR_EXCEPTION_IF(createQuery.storage->settings,
            "Persisted broker table %Qv does not support a SETTINGS clause",
            storageId.getFullTableName());
        topic = GetBrokerTopicConfigurationOrThrow(context, collectionName);
    } catch (const std::exception& ex) {
        // Keep incompatible definitions available for catalog lookup and drop.
        topic = TError(ex);
        if (columns.getAllPhysical().empty()) {
            columns = GetRawBrokerColumns();
        }
    }
    return std::make_shared<TStorageBrokerTopic>(storageId, std::move(topic), std::move(columns));
}

void RegisterStorageBrokerTopic(DB::StorageFactory& factory)
{
    factory.registerStorage(BrokerTopicEngineName, [] (const DB::StorageFactory::Arguments& args) -> DB::StoragePtr {
        auto database = DB::DatabaseCatalog::instance().getDatabase(args.table_id.database_name);
        THROW_ERROR_EXCEPTION_IF(!dynamic_cast<TYtDatabaseBase*>(database.get()),
            "Tables with engine %Qv must be created in a CHYT database",
            args.engine_name);
        THROW_ERROR_EXCEPTION_IF(
            !args.query.columns_list || !args.query.columns_list->columns ||
            args.query.select || !args.columns.getDefaults().empty(),
            "Engine %Qv requires explicit column declarations without defaults",
            args.engine_name);
        const auto& collectionName = GetBrokerTableCollectionName(args.query);
        auto topic = GetBrokerTopicConfigurationOrThrow(args.getLocalContext(), collectionName);
        ValidateRawBrokerColumns(args.columns);
        return std::make_shared<TStorageBrokerTopic>(args.table_id, std::move(topic), args.columns);
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
