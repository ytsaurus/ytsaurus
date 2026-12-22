#include "broker_topic.h"

#include "config.h"
#include "cypress_object_repository.h"
#include "host.h"
#include "query_context.h"
#include "table_functions.h"
#include "yt_database_base.h"

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/actions/invoker.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/error.h>
#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/ytree/convert.h>

#include <Access/Common/AccessFlags.h>

#include <Columns/IColumn.h>

#include <Core/Block.h>
#include <Core/Settings.h>

#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>

#include <Common/NamedCollections/NamedCollections.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>

#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>
#include <Formats/ProtobufReader.h>
#include <Formats/ProtobufSerializer.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/evaluateConstantExpression.h>

#include <IO/CompressionMethod.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>

#include <Processors/Executors/StreamingFormatExecutor.h>

#include <Processors/ISource.h>

#include <QueryPipeline/Pipe.h>

#include <Storages/Kafka/KafkaSettings.h>

#include <Storages/IStorage.h>
#include <Storages/StorageFactory.h>

#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <DBPoco/Util/AbstractConfiguration.h>

#include <cppkafka/consumer.h>
#include <cppkafka/message.h>
#include <cppkafka/metadata.h>
#include <cppkafka/producer.h>
#include <cppkafka/queue.h>
#include <cppkafka/topic.h>

#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/descriptor_database.h>

#include <util/stream/file.h>

#include <util/string/ascii.h>
#include <util/string/join.h>
#include <util/string/split.h>
#include <util/string/strip.h>

#include <util/system/env.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iterator>
#include <limits>
#include <list>
#include <mutex>
#include <span>
#include <string_view>
#include <tuple>
#include <utility>

namespace DB::Setting {

extern const SettingsUInt64 preferred_block_size_bytes;

} // namespace DB::Setting

namespace DB::KafkaSetting {

extern const KafkaSettingsString kafka_broker_list;
extern const KafkaSettingsString kafka_format;
extern const KafkaSettingsString kafka_group_name;
extern const KafkaSettingsMilliseconds kafka_poll_timeout_ms;
extern const KafkaSettingsString kafka_schema;
extern const KafkaSettingsString kafka_topic_list;

} // namespace DB::KafkaSetting

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

namespace {

struct TBrokerDescriptorSet
{
    std::string FilePath;
    std::string MessageType;
};

struct TBrokerPayloadFormat
{
    std::string Format;
    std::string Schema;
    std::optional<DB::CompressionMethod> FixedCompression;
    std::optional<TBrokerDescriptorSet> DescriptorSet;
};

struct TBrokerTopicConfiguration
{
    DB::NamedCollectionPtr Collection;
    std::string Brokers;
    std::string Topic;
    std::string GroupName;
    std::string SecurityProtocol;
    std::string PasswordEnvironmentVariable;
    std::optional<TDuration> PollTimeout;
    bool PollTimeoutFromSql = false;
    std::optional<TBrokerPayloadFormat> PayloadFormat;
};

bool UsesSasl(std::string_view securityProtocol)
{
    return securityProtocol == "SASL_SSL" || securityProtocol == "SASL_PLAINTEXT";
}

cppkafka::Configuration CreateBrokerConnectionSettings(const TBrokerTopicConfiguration& topic)
{
    cppkafka::Configuration settings{
        {"bootstrap.servers", topic.Brokers},
        {"security.protocol", topic.SecurityProtocol},
        {"client.id", "chyt-broker"},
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
        settings.set(
            "sasl.mechanisms",
            topic.Collection->getAnyOrDefault<std::string>(
                {"kafka.sasl_mechanisms", "kafka.sasl_mechanism"},
                "PLAIN"));
        settings.set("sasl.username", topic.Collection->get<std::string>("kafka.sasl_username"));
        settings.set("sasl.password", password);
    }
    return settings;
}

std::shared_ptr<cppkafka::Consumer> CreateBrokerConsumer(const TBrokerTopicConfiguration& topic)
{
    auto settings = CreateBrokerConnectionSettings(topic);
    settings.set({
        {"group.id", topic.GroupName},
        {"check.crcs", false},
        {"enable.auto.commit", false},
        {"enable.auto.offset.store", false},
        {"enable.partition.eof", true},
        {"isolation.level", "read_committed"},
        {"auto.offset.reset", "error"},
    });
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

std::vector<TBrokerReadRange> GetBrokerSnapshot(
    cppkafka::Consumer* consumer,
    const std::string& topicName,
    TDuration metadataRequestTimeout)
{
    NProfiling::TWallTimer timer;
    auto getRemainingTimeout = [&] {
        auto remainingTimeout = metadataRequestTimeout - timer.GetElapsedTime();
        THROW_ERROR_EXCEPTION_IF(remainingTimeout == TDuration::Zero(),
            "Timed out fetching metadata and offsets for broker topic %Qv",
            topicName);
        return ToKafkaTimeout(remainingTimeout);
    };

    auto topic = consumer->get_topic(topicName);
    auto metadata = consumer->get_metadata(topic, getRemainingTimeout());
    ValidateBrokerError(metadata.get_error(), topicName);

    std::vector<TBrokerReadRange> result;
    for (const auto& partition : metadata.get_partitions()) {
        ValidateBrokerError(partition.get_error(), topicName);
        auto partitionIndex = static_cast<int>(partition.get_id());
        auto [first, end] = consumer->query_offsets({topicName, partitionIndex}, getRemainingTimeout());
        result.push_back({
            .PartitionIndex = partitionIndex,
            .StartOffset = first,
            .EndOffset = end,
        });
    }
    std::ranges::sort(result, {}, &TBrokerReadRange::PartitionIndex);
    return result;
}

class TBrokerMetadataRequest
{
public:
    TBrokerMetadataRequest(std::shared_ptr<cppkafka::Producer> client, std::string topic, TDuration timeout)
        : Client_(std::move(client))
        , Topic_(std::move(topic))
        , Timeout_(timeout)
    { }

    std::optional<std::string> FetchTopicId() const
    {
        auto [event, description] = DescribeTopic();
        return GetTopicId(description);
    }

    TBrokerTopicSnapshot FetchSnapshot() const
    {
        auto [event, description] = DescribeTopic();
        TBrokerTopicSnapshot snapshot;
        snapshot.TopicId = GetTopicId(description);

        size_t partitionCount = 0;
        auto* partitions = rd_kafka_TopicDescription_partitions(description, &partitionCount);
        if (!partitionCount) {
            return snapshot;
        }

        auto& ranges = snapshot.Ranges;
        ranges.reserve(partitionCount);
        for (const auto* partition : std::span(partitions, partitionCount)) {
            ranges.push_back({
                .PartitionIndex = rd_kafka_TopicPartitionInfo_partition(partition),
                .StartOffset = -1,
                .EndOffset = -1,
            });
        }
        std::ranges::sort(ranges, {}, &TBrokerReadRange::PartitionIndex);

        // Retention can advance the earliest offset between requests.
        auto firstOffsets = RequestOffsets(ranges, RD_KAFKA_OFFSET_SPEC_EARLIEST);
        ReadOffsets(firstOffsets, &ranges, &TBrokerReadRange::StartOffset);
        auto endOffsets = RequestOffsets(ranges, RD_KAFKA_OFFSET_SPEC_LATEST);
        ReadOffsets(endOffsets, &ranges, &TBrokerReadRange::EndOffset);
        for (const auto& range : ranges) {
            THROW_ERROR_EXCEPTION_IF(range.StartOffset < 0 || range.EndOffset < range.StartOffset,
                "Invalid broker offsets [%v, %v) for topic %Qv partition %v",
                range.StartOffset,
                range.EndOffset,
                Topic_,
                range.PartitionIndex);
        }

        auto topicId = FetchTopicId();
        THROW_ERROR_EXCEPTION_IF(topicId != snapshot.TopicId,
            "ID of broker topic %Qv changed while fetching offsets",
            Topic_)
            .With("expected_topic_id", snapshot.TopicId)
            .With("actual_topic_id", topicId);

        return snapshot;
    }

private:
    using TEventPtr = std::unique_ptr<rd_kafka_event_t, decltype(&rd_kafka_event_destroy)>;
    using TOptionsPtr = std::unique_ptr<rd_kafka_AdminOptions_t, decltype(&rd_kafka_AdminOptions_destroy)>;

    struct TDescription
    {
        TEventPtr Event;
        const rd_kafka_TopicDescription_t* Description = nullptr;
    };

    const std::shared_ptr<cppkafka::Producer> Client_;
    const std::string Topic_;
    const TDuration Timeout_;
    const NProfiling::TWallTimer Timer_;

    int GetRemainingTimeout() const
    {
        auto remaining = Timeout_ - Timer_.GetElapsedTime();
        THROW_ERROR_EXCEPTION_IF(remaining == TDuration::Zero(),
            "Timed out fetching metadata and offsets for broker topic %Qv",
            Topic_);
        // librdkafka limits Admin request timeouts to one hour.
        return static_cast<int>(ToKafkaTimeout(std::min(remaining, TDuration::Hours(1))).count());
    }

    TOptionsPtr CreateOptions(rd_kafka_admin_op_t operation) const
    {
        TOptionsPtr options(
            rd_kafka_AdminOptions_new(Client_->get_handle(), operation),
            rd_kafka_AdminOptions_destroy);
        auto error = rd_kafka_AdminOptions_set_request_timeout(
            options.get(),
            GetRemainingTimeout(),
            /*errstr*/ nullptr,
            /*errstr_size*/ 0);
        ValidateBrokerError(error, Topic_);
        return options;
    }

    TEventPtr Poll(const cppkafka::Queue& queue) const
    {
        TEventPtr event(
            rd_kafka_queue_poll(queue.get_handle(), GetRemainingTimeout()),
            rd_kafka_event_destroy);
        THROW_ERROR_EXCEPTION_IF(!event,
            "Timed out fetching metadata and offsets for broker topic %Qv",
            Topic_);
        ValidateBrokerError(rd_kafka_event_error(event.get()), Topic_);
        return event;
    }

    TDescription DescribeTopic() const
    {
        auto* handle = Client_->get_handle();
        auto queue = cppkafka::Queue(rd_kafka_queue_new(handle));
        const char* name = Topic_.c_str();
        auto topics = std::unique_ptr<rd_kafka_TopicCollection_t, decltype(&rd_kafka_TopicCollection_destroy)>(
            rd_kafka_TopicCollection_of_topic_names(&name, /*topics_cnt*/ 1),
            rd_kafka_TopicCollection_destroy);
        auto options = CreateOptions(RD_KAFKA_ADMIN_OP_DESCRIBETOPICS);
        rd_kafka_DescribeTopics(handle, topics.get(), options.get(), queue.get_handle());
        auto event = Poll(queue);
        auto* result = rd_kafka_event_DescribeTopics_result(event.get());
        THROW_ERROR_EXCEPTION_IF(!result, "Missing metadata result for broker topic %Qv", Topic_);

        size_t count = 0;
        auto* descriptions = rd_kafka_DescribeTopics_result_topics(result, &count);
        THROW_ERROR_EXCEPTION_IF(count != 1, "Missing metadata for broker topic %Qv", Topic_);
        if (auto* error = rd_kafka_TopicDescription_error(descriptions[0])) {
            ValidateBrokerError(rd_kafka_error_code(error), Topic_);
        }

        return {
            .Event = std::move(event),
            .Description = descriptions[0],
        };
    }

    std::optional<std::string> GetTopicId(const rd_kafka_TopicDescription_t* description) const
    {
        auto* id = rd_kafka_TopicDescription_topic_id(description);
        if (!rd_kafka_Uuid_most_significant_bits(id) && !rd_kafka_Uuid_least_significant_bits(id)) {
            return std::nullopt;
        }
        auto* encodedId = rd_kafka_Uuid_base64str(id);
        THROW_ERROR_EXCEPTION_IF(!encodedId, "Cannot encode ID of broker topic %Qv", Topic_);
        return encodedId;
    }

    cppkafka::Queue RequestOffsets(
        std::span<const TBrokerReadRange> ranges,
        rd_kafka_OffsetSpec_t offsetSpec) const
    {
        auto request = std::unique_ptr<rd_kafka_topic_partition_list_t, decltype(&rd_kafka_topic_partition_list_destroy)>(
            rd_kafka_topic_partition_list_new(ranges.size()),
            rd_kafka_topic_partition_list_destroy);
        for (const auto& range : ranges) {
            rd_kafka_topic_partition_list_add(request.get(), Topic_.c_str(), range.PartitionIndex)->offset = offsetSpec;
        }

        auto* handle = Client_->get_handle();
        auto queue = cppkafka::Queue(rd_kafka_queue_new(handle));
        auto options = CreateOptions(RD_KAFKA_ADMIN_OP_LISTOFFSETS);
        auto error = std::unique_ptr<rd_kafka_error_t, decltype(&rd_kafka_error_destroy)>(
            rd_kafka_AdminOptions_set_isolation_level(options.get(), RD_KAFKA_ISOLATION_LEVEL_READ_COMMITTED),
            rd_kafka_error_destroy);
        if (error) {
            ValidateBrokerError(rd_kafka_error_code(error.get()), Topic_);
        }
        rd_kafka_ListOffsets(handle, request.get(), options.get(), queue.get_handle());
        return queue;
    }

    void ReadOffsets(
        const cppkafka::Queue& queue,
        std::vector<TBrokerReadRange>* ranges,
        i64 TBrokerReadRange::*member) const
    {
        auto event = Poll(queue);
        auto* offsets = rd_kafka_event_ListOffsets_result(event.get());
        THROW_ERROR_EXCEPTION_IF(!offsets, "Missing offsets result for broker topic %Qv", Topic_);
        size_t count = 0;
        auto* infos = rd_kafka_ListOffsets_result_infos(offsets, &count);
        for (const auto* info : std::span(infos, count)) {
            auto* partition = rd_kafka_ListOffsetsResultInfo_topic_partition(info);
            ValidateBrokerError(partition->err, Topic_);
            auto it = std::ranges::lower_bound(
                *ranges,
                partition->partition,
                std::ranges::less{},
                &TBrokerReadRange::PartitionIndex);
            THROW_ERROR_EXCEPTION_IF(it == ranges->end() || it->PartitionIndex != partition->partition,
                "Unexpected partition %v in broker topic %Qv",
                partition->partition,
                Topic_);
            (*it).*member = partition->offset;
        }
    }
};

std::string GetBrokerPayloadCodec(const cppkafka::Message& message)
{
    for (const auto& header : message.get_header_list()) {
        if (header.get_name() == "__codec" && header.get_value()) {
            return header.get_value();
        }
    }
    return "RAW";
}

DB::CompressionMethod GetPayloadCompressionMethod(const std::string& codec)
{
    if (AsciiEqualsIgnoreCase(codec, "RAW")) {
        return DB::CompressionMethod::None;
    }
    return DB::chooseCompressionMethod(/*path*/ "", codec);
}

class TBrokerMessageDecoder
{
public:
    TBrokerMessageDecoder(
        const TBrokerPayloadFormat& format,
        DB::Block header,
        std::vector<std::pair<ssize_t, ssize_t>> projection,
        const DB::ContextPtr& context,
        size_t maxBlockSize)
        : FixedCompression_(format.FixedCompression)
        , Header_(std::move(header))
        , Projection_(std::move(projection))
        , DescriptorPool_(&DescriptorDatabase_)
    {
        auto formatSettings = DB::getFormatSettings(context);
        if (format.DescriptorSet) {
            InitializeDescriptorReader(*format.DescriptorSet, formatSettings.protobuf.input_flatten_google_wrappers);
        } else {
            formatSettings.schema.format_schema = format.Schema;
            auto input = DB::FormatFactory::instance().getInput(
                format.Format,
                EmptyBuffer_,
                Header_,
                context,
                maxBlockSize,
                formatSettings,
                /*max_parsing_threads*/ 1);
            Executor_ = std::make_unique<DB::StreamingFormatExecutor>(Header_, std::move(input));
        }
    }

    i64 AddRecord(const cppkafka::Message& message)
    {
        auto compression = FixedCompression_
            ? *FixedCompression_
            : GetPayloadCompressionMethod(GetBrokerPayloadCodec(message));
        const auto& payload = message.get_payload();
        const auto* data = reinterpret_cast<const char*>(payload.get_data());
        std::string_view value(data ? data : "", payload.get_size());
        std::string decompressed;
        if (!value.empty() && compression != DB::CompressionMethod::None) {
            auto buffer = DB::wrapReadBufferWithCompressionMethod(
                std::make_unique<DB::ReadBufferFromMemory>(value.data(), value.size()),
                compression);
            constexpr i64 MaxDecodedRecordSize = 64_MBs;
            while (!buffer->eof()) {
                auto available = static_cast<i64>(buffer->available());
                THROW_ERROR_EXCEPTION_IF(std::ssize(decompressed) + available > MaxDecodedRecordSize,
                    "Decoded broker record exceeds %v bytes",
                    MaxDecodedRecordSize);
                decompressed.append(buffer->position(), available);
                buffer->position() += available;
            }
            value = decompressed;
        }

        DB::ReadBufferFromMemory buffer(value.data(), value.size());
        if (Executor_) {
            auto rowCount = value.empty() ? 0 : Executor_->execute(buffer);
            THROW_ERROR_EXCEPTION_IF(rowCount > 1, "Broker message must decode to one row");
            if (rowCount == 0) {
                auto columns = Header_.cloneEmptyColumns();
                for (auto& column : columns) {
                    column->insertDefault();
                }
                Executor_->insertChunk(DB::Chunk(std::move(columns), /*num_rows*/ 1));
            }
        } else if (value.empty()) {
            DescriptorSerializer_->insertDefaults(DescriptorColumns_.front()->size());
        } else {
            DescriptorReader_->setReadBuffer(buffer);
            DescriptorSerializer_->readRow(DescriptorColumns_.front()->size());
            DescriptorReader_->setReadBuffer(EmptyBuffer_);
        }
        return std::ssize(value);
    }

    void ProjectColumns(DB::MutableColumns& columns)
    {
        auto decoded = Executor_
            ? Executor_->getResultColumns()
            : std::exchange(DescriptorColumns_, Header_.cloneEmptyColumns());
        if (DescriptorSerializer_) {
            DescriptorSerializer_->setColumns(DescriptorColumns_.data(), DescriptorColumns_.size());
        }
        for (const auto& [outputIndex, decodedIndex] : Projection_) {
            columns[outputIndex] = std::move(decoded[decodedIndex]);
        }
    }

private:
    const std::optional<DB::CompressionMethod> FixedCompression_;
    const DB::Block Header_;
    const std::vector<std::pair<ssize_t, ssize_t>> Projection_;

    google::protobuf::SimpleDescriptorDatabase DescriptorDatabase_;
    google::protobuf::DescriptorPool DescriptorPool_;
    DB::EmptyReadBuffer EmptyBuffer_;
    std::unique_ptr<DB::StreamingFormatExecutor> Executor_;
    std::unique_ptr<DB::ProtobufReader> DescriptorReader_;
    std::unique_ptr<DB::ProtobufSerializer> DescriptorSerializer_;
    DB::MutableColumns DescriptorColumns_;

    void InitializeDescriptorReader(const TBrokerDescriptorSet& settings, bool flattenGoogleWrappers)
    {
        google::protobuf::FileDescriptorSet descriptors;
        THROW_ERROR_EXCEPTION_IF(!descriptors.ParseFromString(TFileInput(settings.FilePath).ReadAll()),
            "Invalid broker Protobuf descriptor set %v",
            settings.FilePath);
        for (const auto& file : descriptors.file()) {
            THROW_ERROR_EXCEPTION_IF(!DescriptorDatabase_.Add(file),
                "Cannot load file %Qv from broker Protobuf descriptor set",
                file.name());
        }
        const auto* descriptor = DescriptorPool_.FindMessageTypeByName(settings.MessageType);
        THROW_ERROR_EXCEPTION_IF(!descriptor,
            "Broker Protobuf descriptor set does not define message %Qv",
            settings.MessageType);
        DescriptorReader_ = std::make_unique<DB::ProtobufReader>(EmptyBuffer_);
        std::vector<size_t> missingColumnIndices;
        DescriptorSerializer_ = DB::ProtobufSerializer::create(
            Header_.getNames(),
            Header_.getDataTypes(),
            missingColumnIndices,
            DB::ProtobufSchemas::DescriptorHolder(/*importer*/ nullptr, descriptor),
            /*with_length_delimiter*/ false,
            /*with_envelope*/ false,
            flattenGoogleWrappers,
            *DescriptorReader_);
        DescriptorColumns_ = Header_.cloneEmptyColumns();
        DescriptorSerializer_->setColumns(DescriptorColumns_.data(), DescriptorColumns_.size());
    }
};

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
        size_t preferredBlockSizeBytes,
        std::unique_ptr<TBrokerMessageDecoder> decoder,
        bool validateEndOffset)
        : DB::ISource(std::move(header))
        , Topic_(std::move(topic))
        , Config_(std::move(config))
        , PollTimeout_(pollTimeout)
        , Ranges_(std::move(ranges))
        , MaxBlockSize_(std::clamp<size_t>(maxBlockSize, /*lo*/ 1, std::numeric_limits<i64>::max()))
        , PreferredBlockSizeBytes_(std::min<size_t>(preferredBlockSizeBytes, std::numeric_limits<i64>::max()))
        , Consumer_(std::move(consumer))
        , Decoder_(std::move(decoder))
        , ValidateEndOffset_(validateEndOffset)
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
    const std::unique_ptr<TBrokerMessageDecoder> Decoder_;
    const bool ValidateEndOffset_;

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
            THROW_ERROR_EXCEPTION_IF(ValidateEndOffset_ && atEnd && offset < range.EndOffset,
                "Broker topic %Qv partition %v ended at offset %v before assigned end offset %v",
                Topic_,
                range.PartitionIndex,
                offset,
                range.EndOffset);
            if (atEnd || offset >= range.EndOffset) {
                ++RangeIndex_;
                NextOffset_.reset();
                continue;
            }
            const auto& payload = message.get_payload();
            const auto& key = message.get_key();
            if (Decoder_) {
                try {
                    byteCount += Decoder_->AddRecord(message);
                } catch (const std::exception& ex) {
                    THROW_ERROR_EXCEPTION("Cannot decode record from broker topic %Qv", Topic_)
                        .With("partition", range.PartitionIndex)
                        .With("offset", offset)
                        .With(TError(ex));
                }
            }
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
        if (Decoder_) {
            Decoder_->ProjectColumns(columns);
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

void ValidateBrokerColumns(const DB::ColumnsDescription& columns, bool hasPayloadFormat)
{
    const auto& rawColumns = GetRawBrokerColumns();
    const auto physicalColumns = columns.getAllPhysical();
    THROW_ERROR_EXCEPTION_IF(physicalColumns.empty(),
        "Broker table requires at least one physical column");
    for (const auto& column : physicalColumns) {
        if (!rawColumns.has(column.name)) {
            THROW_ERROR_EXCEPTION_IF(!hasPayloadFormat,
                "Unknown raw broker column %Qv",
                column.name);
            continue;
        }
        const auto& expectedType = rawColumns.get(column.name).type;
        THROW_ERROR_EXCEPTION_IF(!column.type->equals(*expectedType),
            "Broker column %Qv must have type %Qv",
            column.name,
            expectedType->getName());
    }
}

struct TBrokerTableReadRange
{
    std::string SourceIdentity;
    TBrokerReadRange Range;
};

using TSerializedBrokerTableReadRange = std::tuple<
    NObjectClient::TObjectId,
    std::string,
    int,
    i64,
    i64
>;

// A named collection can change the broker source without changing the table object ID.
std::string ComputeBrokerSourceIdentity(const TBrokerTopicConfiguration& topic)
{
    std::vector<std::string> brokers;
    for (const auto& token : StringSplitter(topic.Brokers).Split(',')) {
        auto broker = StripString(token.Token());
        if (!broker.empty()) {
            brokers.push_back(std::string(broker));
        }
    }
    std::ranges::sort(brokers);
    auto duplicates = std::ranges::unique(brokers);
    brokers.erase(duplicates.begin(), duplicates.end());
    auto user = topic.Collection && UsesSasl(topic.SecurityProtocol)
        ? topic.Collection->getOrDefault<std::string>("kafka.sasl_username", "")
        : "";
    auto identity = Format("%Qv/%Qv/%Qv/%Qv",
        topic.SecurityProtocol,
        JoinSeq(",", brokers),
        user,
        topic.Topic);
    if (const auto& payload = topic.PayloadFormat) {
        auto codec = payload->FixedCompression ? DB::toContentEncodingName(*payload->FixedCompression) : "auto";
        identity += Format("/%Qv/%Qv/%Qv", payload->Format, payload->Schema, codec);
    }
    return identity;
}

class TStorageBrokerTopic
    : public DB::IStorage
{
public:
    TStorageBrokerTopic(
        DB::StorageID tableId,
        TErrorOr<TBrokerTopicConfiguration> topic,
        DB::ColumnsDescription columns,
        NObjectClient::TObjectId objectId = {},
        std::optional<TBrokerReadRange> readRange = std::nullopt)
        : DB::IStorage(std::move(tableId))
        , Topic_(std::move(topic))
        , ObjectId_(objectId)
        , ReadRange_(std::move(readRange))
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

    const TBrokerTopicConfiguration& GetConfigurationOrThrow() const
    {
        return Topic_.ValueOrThrow();
    }

    std::optional<TPersistedBrokerTableSource> TryGetPersistedSource() const
    {
        if (!ObjectId_) {
            return std::nullopt;
        }
        return TPersistedBrokerTableSource{
            .ObjectId = ObjectId_,
            .SourceIdentity = ComputeBrokerSourceIdentity(GetConfigurationOrThrow()),
        };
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
        const auto& topic = GetConfigurationOrThrow();
        snapshot->check(columnNames);
        auto header = snapshot->getSampleBlockForColumns(columnNames);
        auto decoder = CreateDecoder(topic.PayloadFormat, header, snapshot, context, maxBlockSize);
        auto* queryContext = GetQueryContext(context);
        const auto& config = queryContext->Host->GetConfig()->BrokerReader;
        auto consumer = CreateBrokerConsumer(topic);
        auto pollTimeout = topic.PollTimeout.value_or(config->PollTimeout);
        if (topic.PollTimeoutFromSql) {
            pollTimeout = std::min(pollTimeout, config->PollTimeout);
        }

        auto ranges = ReadRange_
            ? std::vector{*ReadRange_}
            : GetBrokerSnapshot(consumer.get(), topic.Topic, config->MetadataRequestTimeout);
        return DB::Pipe(std::make_shared<TBrokerSource>(
            std::move(header),
            topic.Topic,
            config,
            pollTimeout,
            std::move(ranges),
            std::move(consumer),
            maxBlockSize,
            context->getSettingsRef()[DB::Setting::preferred_block_size_bytes],
            std::move(decoder),
            /*validateEndOffset*/ ReadRange_.has_value()));
    }

private:
    const TErrorOr<TBrokerTopicConfiguration> Topic_;
    const NObjectClient::TObjectId ObjectId_;
    const std::optional<TBrokerReadRange> ReadRange_;

    static std::unique_ptr<TBrokerMessageDecoder> CreateDecoder(
        const std::optional<TBrokerPayloadFormat>& payloadFormat,
        const DB::Block& header,
        const DB::StorageSnapshotPtr& snapshot,
        const DB::ContextPtr& context,
        size_t maxBlockSize)
    {
        if (!payloadFormat) {
            return nullptr;
        }

        const auto& rawColumns = GetRawBrokerColumns();
        DB::Block payloadHeader;
        for (const auto& column : snapshot->metadata->getSampleBlockNonMaterialized()) {
            if (!rawColumns.has(column.name)) {
                payloadHeader.insert(column);
            }
        }

        std::vector<std::pair<ssize_t, ssize_t>> projection;
        auto columnCount = static_cast<ssize_t>(header.columns());
        for (ssize_t index = 0; index < columnCount; ++index) {
            const auto& column = header.getByPosition(index);
            if (!rawColumns.has(column.name)) {
                projection.emplace_back(index, static_cast<ssize_t>(payloadHeader.getPositionByName(column.name)));
            }
        }
        if (projection.empty()) {
            return nullptr;
        }

        return std::make_unique<TBrokerMessageDecoder>(
            *payloadFormat,
            std::move(payloadHeader),
            std::move(projection),
            context,
            maxBlockSize);
    }
};

std::optional<std::string> TryGetBrokerTableCollectionName(const DB::ASTCreateQuery& createQuery)
{
    const auto* engine = createQuery.storage ? createQuery.storage->engine : nullptr;
    THROW_ERROR_EXCEPTION_IF(!engine || engine->name != BrokerTopicEngineName,
        "Persisted broker table requires engine %Qv",
        BrokerTopicEngineName);
    if (!engine->arguments || engine->arguments->children.empty()) {
        return std::nullopt;
    }
    THROW_ERROR_EXCEPTION_IF(engine->arguments->children.size() != 1,
        "BrokerTopic accepts at most one named collection");
    const auto& argument = engine->arguments->children[0];
    if (const auto* identifier = argument->as<DB::ASTIdentifier>()) {
        return identifier->name();
    }
    const auto* literal = argument->as<DB::ASTLiteral>();
    THROW_ERROR_EXCEPTION_IF(!literal || literal->value.getType() != DB::Field::Types::String,
        "Broker named collection must be an identifier or a string literal");
    return literal->value.safeGet<std::string>();
}

bool IsBrokerTopicSetting(std::string_view name)
{
    return name == "kafka_format" || name == "kafka_schema" || name == "logbroker_payload_codec" ||
        name == "kafka_broker_list" || name == "kafka_topic_list" ||
        name == "kafka_group_name" || name == "kafka_poll_timeout_ms";
}

std::optional<TBrokerPayloadFormat> ParseBrokerPayloadFormat(
    const DB::KafkaSettings& kafkaSettings,
    const std::optional<std::string>& payloadCodec,
    const DB::ContextPtr& context)
{
    if (!kafkaSettings[DB::KafkaSetting::kafka_format].changed &&
        !kafkaSettings[DB::KafkaSetting::kafka_schema].changed &&
        !payloadCodec)
    {
        return std::nullopt;
    }

    auto format = kafkaSettings[DB::KafkaSetting::kafka_format].value;
    auto schema = kafkaSettings[DB::KafkaSetting::kafka_schema].value;
    auto codec = payloadCodec.value_or("auto");
    THROW_ERROR_EXCEPTION_IF(format.empty(), "BrokerTopic requires kafka_format when payload settings are specified");
    THROW_ERROR_EXCEPTION_IF(!DB::FormatFactory::instance().isInputFormat(format),
        "BrokerTopic requires an input format, got %Qv",
        format);
    THROW_ERROR_EXCEPTION_IF(codec.empty(), "BrokerTopic logbroker_payload_codec must be nonempty");

    auto separator = schema.find(':');
    bool protobufSingle = AsciiEqualsIgnoreCase(format, "ProtobufSingle");
    if (protobufSingle || AsciiEqualsIgnoreCase(format, "Protobuf") || AsciiEqualsIgnoreCase(format, "ProtobufList")) {
        THROW_ERROR_EXCEPTION_IF(separator == std::string::npos || separator == 0 || separator + 1 == schema.size(),
            "BrokerTopic kafka_schema must have the form 'file:Message' for format %Qv",
            format);
    }

    std::optional<TBrokerDescriptorSet> descriptorSet;
    if (!schema.empty()) {
        auto fileName = schema.substr(0, separator);
        THROW_ERROR_EXCEPTION_IF(fileName.empty() || fileName == "." || fileName == ".." ||
            fileName.find_first_of("/\\") != std::string::npos || fileName.find('\0') != std::string::npos,
            "BrokerTopic kafka_schema must name a file in the configured schema directory");
        const auto extension = std::filesystem::path(fileName).extension();
        if (protobufSingle && !extension.empty() && extension != ".proto") {
            descriptorSet = TBrokerDescriptorSet{
                .FilePath = (std::filesystem::path(context->getFormatSchemaPath()) / fileName).string(),
                .MessageType = schema.substr(separator + 1),
            };
        }
    }

    return TBrokerPayloadFormat{
        .Format = std::move(format),
        .Schema = std::move(schema),
        .FixedCompression = codec == "auto" ? std::nullopt : std::make_optional(GetPayloadCompressionMethod(codec)),
        .DescriptorSet = std::move(descriptorSet),
    };
}

TBrokerTopicConfiguration GetBrokerTopicConfigurationOrThrow(
    const DB::ASTCreateQuery& createQuery,
    const DB::ColumnsDescription& columns,
    const DB::ContextPtr& context)
{
    auto collectionName = TryGetBrokerTableCollectionName(createQuery);
    const auto& storage = *createQuery.storage;

    DB::NamedCollectionPtr collection;
    if (collectionName) {
        auto& collections = DB::NamedCollectionFactory::instance();
        collections.loadIfNot();
        collection = collections.tryGet(*collectionName);
        THROW_ERROR_EXCEPTION_IF(!collection || collection->getSourceId() != DB::NamedCollection::SourceId::CONFIG,
            "BrokerTopic requires a server-configured named collection %Qv",
            *collectionName);
    }

    auto securityProtocol = collection
        ? collection->getOrDefault<std::string>("kafka.security_protocol", "PLAINTEXT")
        : "PLAINTEXT";
    std::ranges::transform(securityProtocol, securityProtocol.begin(), [] (char ch) {
        return AsciiToUpper(ch);
    });

    DB::KafkaSettings settings;
    if (collection) {
        settings.loadFromNamedCollection(collection->duplicate());
    }

    auto usesSasl = UsesSasl(securityProtocol);
    bool pollTimeoutFromSql = false;
    std::optional<std::string> codec;
    if (storage.settings) {
        THROW_ERROR_EXCEPTION_IF(
            !storage.settings->default_settings.empty() || !storage.settings->query_parameters.empty(),
            "BrokerTopic settings require explicit values");
        auto kafkaSettingsAst = std::make_shared<DB::ASTSetQuery>();
        kafkaSettingsAst->is_standalone = false;
        kafkaSettingsAst->changes.reserve(storage.settings->changes.size());
        for (const auto& change : storage.settings->changes) {
            THROW_ERROR_EXCEPTION_IF(!IsBrokerTopicSetting(change.name),
                "Unknown BrokerTopic setting %Qv",
                change.name);
            // Redirecting SASL credentials requires an explicit opt-in from the collection owner.
            auto overridableByDefault = !usesSasl || change.name != "kafka_broker_list";
            THROW_ERROR_EXCEPTION_IF(collection && !collection->isOverridable(change.name, overridableByDefault),
                "BrokerTopic setting %Qv cannot override the named collection",
                change.name);
            if (change.name == "logbroker_payload_codec") {
                codec = change.value.safeGet<std::string>();
                continue;
            }

            pollTimeoutFromSql |= change.name == "kafka_poll_timeout_ms";
            kafkaSettingsAst->changes.push_back(change);
        }

        auto kafkaStorage = storage;
        kafkaStorage.replace(kafkaStorage.settings, kafkaSettingsAst);
        settings.loadFromQuery(kafkaStorage);
    }

    auto payloadFormat = ParseBrokerPayloadFormat(settings, codec, context);
    ValidateBrokerColumns(columns, payloadFormat.has_value());

    auto topic = StripString(settings[DB::KafkaSetting::kafka_topic_list].value);
    const auto& brokers = settings[DB::KafkaSetting::kafka_broker_list].value;
    const auto& groupName = settings[DB::KafkaSetting::kafka_group_name].value;

    const std::pair<std::string_view, std::string_view> connectionSettings[] = {
        {"kafka_topic_list", topic},
        {"kafka_broker_list", brokers},
        {"kafka_group_name", groupName},
    };
    for (const auto& [name, value] : connectionSettings) {
        THROW_ERROR_EXCEPTION_IF(value.find('\0') != std::string_view::npos,
            "BrokerTopic setting %Qv contains a NUL byte",
            name)
            .With("named_collection", collectionName);
    }

    THROW_ERROR_EXCEPTION_IF(topic.empty() || topic.find(',') != std::string::npos,
        "BrokerTopic requires exactly one Kafka topic in kafka_topic_list")
        .With("named_collection", collectionName);
    THROW_ERROR_EXCEPTION_IF(brokers.find_first_not_of(", \t\n\v\f\r") == std::string::npos,
        "BrokerTopic requires at least one broker in kafka_broker_list")
        .With("named_collection", collectionName);

    std::string passwordEnvironmentVariable;
    if (collectionName && usesSasl) {
        // Read the from_env directive from server config since named collections only copy values.
        passwordEnvironmentVariable = context->getConfigRef().getString(
            Format("named_collections.%v.kafka.sasl_password[@from_env]", *collectionName),
            "");
        THROW_ERROR_EXCEPTION_IF(
            collection->getOrDefault<std::string>("kafka.sasl_username", "").empty() ||
            (passwordEnvironmentVariable.empty() &&
                collection->getOrDefault<std::string>("kafka.sasl_password", "").empty()),
            "Broker named collection %Qv requires a SASL username and password",
            *collectionName);
    }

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
        .PollTimeoutFromSql = pollTimeoutFromSql,
        .PayloadFormat = std::move(payloadFormat),
    };
}

DB::StoragePtr CreateStorageBrokerTableImpl(
    const DB::StorageID& storageId,
    const DB::ASTCreateQuery& createQuery,
    NObjectClient::TObjectId objectId,
    const DB::ContextPtr& context,
    const TBrokerTableReadRange* request)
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
        topic = GetBrokerTopicConfigurationOrThrow(createQuery, columns, context);
    } catch (const std::exception& ex) {
        // Keep incompatible definitions available for catalog lookup and drop.
        topic = TError(ex);
        if (columns.getAllPhysical().empty()) {
            columns = GetRawBrokerColumns();
        }
    }
    std::optional<TBrokerReadRange> range;
    if (request) {
        THROW_ERROR_EXCEPTION_IF(request->SourceIdentity != ComputeBrokerSourceIdentity(topic.ValueOrThrow()),
            "Broker table %Qv changed after the materialized view was created",
            storageId.getFullTableName());
        range = request->Range;
    }
    return std::make_shared<TStorageBrokerTopic>(storageId, std::move(topic), std::move(columns), objectId, range);
}

DB::StoragePtr CreateStorageBrokerTopicRange(
    const DB::StorageID& storageId,
    const std::string& serializedRange,
    const DB::ContextPtr& context)
{
    context->checkAccess(DB::AccessType::SELECT, storageId);

    auto [objectId, sourceIdentity, partition, begin, end] =
        NYTree::ConvertTo<TSerializedBrokerTableReadRange>(NYson::TYsonString(serializedRange));
    THROW_ERROR_EXCEPTION_IF(!objectId || partition < 0 || begin < 0 || end <= begin,
        "Invalid broker refresh offset range [%v, %v) for partition %v",
        begin,
        end,
        partition);

    auto table = GetQueryContext(context)->Host->GetCypressObjectRepository()->TryGetPersistedTable(storageId);
    THROW_ERROR_EXCEPTION_IF(!table || table->ObjectId != objectId,
        "Broker table %Qv changed after the materialized view was created",
        storageId.getFullTableName());
    TBrokerTableReadRange request{
        .SourceIdentity = std::move(sourceIdentity),
        .Range = {
            .PartitionIndex = partition,
            .StartOffset = begin,
            .EndOffset = end,
        },
    };
    return CreateStorageBrokerTableImpl(
        storageId,
        table->CreateQuery->as<DB::ASTCreateQuery&>(),
        table->ObjectId,
        context,
        &request);
}

class TBrokerTopicRangeTableFunction
    : public DB::ITableFunction
{
public:
    static constexpr auto name = "brokerTopicRange";

    std::string getName() const override
    {
        return name;
    }

    std::vector<size_t> skipAnalysisForArguments(const DB::QueryTreeNodePtr& /*functionNode*/, DB::ContextPtr /*context*/) const override
    {
        return {0};
    }

    void parseArguments(const DB::ASTPtr& functionAst, DB::ContextPtr context) override
    {
        const auto& arguments = functionAst->as<DB::ASTFunction&>().arguments;
        THROW_ERROR_EXCEPTION_IF(!arguments || arguments->children.size() != 2,
            "Table function %Qv requires a broker table name and a serialized range",
            name);
        const auto& args = arguments->children;
        const auto* identifier = args[0]->as<DB::ASTIdentifier>();
        auto table = identifier ? identifier->createTable() : nullptr;
        THROW_ERROR_EXCEPTION_IF(!table, "Table function %Qv requires a broker table identifier", name);

        auto storageId = table->getTableId();
        if (!storageId.hasDatabase()) {
            storageId.database_name = context->getCurrentDatabase();
        }
        auto range = DB::evaluateConstantExpression(args[1], context).first;
        Storage_ = CreateStorageBrokerTopicRange(storageId, range.safeGet<std::string>(), context);
    }

    DB::ColumnsDescription getActualTableStructure(DB::ContextPtr /*context*/, bool /*isInsertQuery*/) const override
    {
        return Storage_->getInMemoryMetadata().getColumns();
    }

private:
    DB::StoragePtr Storage_;

    const char* getStorageTypeName() const override
    {
        return BrokerTopicEngineName;
    }

    DB::StoragePtr executeImpl(
        const DB::ASTPtr& /*functionAst*/,
        DB::ContextPtr /*context*/,
        const std::string& /*tableName*/,
        DB::ColumnsDescription /*cachedColumns*/,
        bool /*isInsertQuery*/) const override
    {
        return Storage_;
    }
};

} // namespace

std::optional<TPersistedBrokerTableSource> TryGetPersistedBrokerTableSource(const DB::StoragePtr& storage)
{
    const auto* brokerStorage = dynamic_cast<const TStorageBrokerTopic*>(storage.get());
    return brokerStorage ? brokerStorage->TryGetPersistedSource() : std::nullopt;
}

DB::ASTPtr BuildBrokerTopicRangeTableFunction(
    const DB::StorageID& storageId,
    NObjectClient::TObjectId objectId,
    const std::string& sourceIdentity,
    const TBrokerReadRange& range)
{
    std::string serializedRange = NYson::ConvertToYsonString(TSerializedBrokerTableReadRange{
        objectId,
        sourceIdentity,
        range.PartitionIndex,
        range.StartOffset,
        range.EndOffset,
    }, NYson::EYsonFormat::Text).ToString();
    return DB::makeASTFunction(
        TBrokerTopicRangeTableFunction::name,
        std::make_shared<DB::ASTTableIdentifier>(storageId),
        std::make_shared<DB::ASTLiteral>(std::move(serializedRange)));
}

class TBrokerMetadataFetcher::TImpl
{
public:
    TBrokerMetadataRequest CreateRequest(const DB::StoragePtr& storage, TDuration timeout)
    {
        NProfiling::TWallTimer timer;
        const auto* brokerStorage = dynamic_cast<const TStorageBrokerTopic*>(storage.get());
        THROW_ERROR_EXCEPTION_IF(!brokerStorage, "Broker metadata requires a BrokerTopic table");
        const auto& topic = brokerStorage->GetConfigurationOrThrow();
        auto client = GetOrCreateClient(topic, timeout - timer.GetElapsedTime());
        return TBrokerMetadataRequest(std::move(client), topic.Topic, timeout - timer.GetElapsedTime());
    }

private:
    struct TClientKey
    {
        DB::NamedCollectionPtr Collection;
        std::string Brokers;
        std::string SecurityProtocol;
        std::string PasswordEnvironmentVariable;

        bool operator==(const TClientKey&) const = default;
    };

    using TProducerPtr = std::shared_ptr<cppkafka::Producer>;

    struct TClient
    {
        TClientKey Key;
        TProducerPtr Producer;
    };

    struct TPendingClient
    {
        TClientKey Key;
        TFuture<TProducerPtr> Future;
    };

    static constexpr int MaxClientCount = 16;

    std::mutex Mutex_;
    std::list<TClient> Clients_;
    std::list<TPendingClient> PendingClients_;

    TProducerPtr FindClientLocked(const TClientKey& key)
    {
        auto it = std::ranges::find(Clients_, key, &TClient::Key);
        if (it == Clients_.end()) {
            return {};
        }
        Clients_.splice(Clients_.begin(), Clients_, it);
        return it->Producer;
    }

    TProducerPtr GetOrCreateClient(const TBrokerTopicConfiguration& topic, TDuration timeout)
    {
        TClientKey key{
            .Collection = topic.Collection,
            .Brokers = topic.Brokers,
            .SecurityProtocol = topic.SecurityProtocol,
            .PasswordEnvironmentVariable = topic.PasswordEnvironmentVariable,
        };
        TPromise<TProducerPtr> promise;
        TFuture<TProducerPtr> future;
        std::list<TPendingClient>::iterator pendingClientIt;
        {
            auto guard = std::lock_guard(Mutex_);
            if (auto client = FindClientLocked(key)) {
                return client;
            }

            pendingClientIt = std::ranges::find(PendingClients_, key, &TPendingClient::Key);
            if (pendingClientIt != PendingClients_.end()) {
                future = pendingClientIt->Future;
            } else {
                promise = NewPromise<TProducerPtr>();
                pendingClientIt = PendingClients_.insert(PendingClients_.end(), {
                    .Key = key,
                    .Future = promise.ToFuture(),
                });
            }
        }
        if (future) {
            return NConcurrency::WaitFor(future.ToUncancelable().WithTimeout(timeout))
                .ValueOrThrow();
        }

        auto removePendingClient = Finally([&] {
            auto guard = std::lock_guard(Mutex_);
            PendingClients_.erase(pendingClientIt);
        });
        try {
            auto client = std::make_shared<cppkafka::Producer>(CreateBrokerConnectionSettings(topic));
            // Admin requests never poll the main queue, where connection errors accumulate.
            auto background = cppkafka::Queue(rd_kafka_queue_get_background(client->get_handle()));
            THROW_ERROR_EXCEPTION_IF(!background, "Cannot start background queue for broker topic %Qv", topic.Topic);
            cppkafka::Queue(rd_kafka_queue_get_main(client->get_handle())).forward_to_queue(background);

            // Closing a client joins its worker threads.
            TProducerPtr evicted;
            {
                auto guard = std::lock_guard(Mutex_);
                Clients_.push_front({
                    .Key = std::move(key),
                    .Producer = client,
                });
                if (std::ssize(Clients_) > MaxClientCount) {
                    evicted = std::move(Clients_.back().Producer);
                    Clients_.pop_back();
                }
            }
            promise.Set(client);
            return client;
        } catch (const std::exception& ex) {
            promise.Set(TError(ex));
            throw;
        }
    }
};

TBrokerMetadataFetcher::TBrokerMetadataFetcher(IInvokerPtr invoker, TDuration timeout)
    : Invoker_(std::move(invoker))
    , Timeout_(timeout)
    , Impl_(std::make_unique<TImpl>())
{ }

TBrokerMetadataFetcher::~TBrokerMetadataFetcher() = default;

TFuture<TBrokerTopicSnapshot> TBrokerMetadataFetcher::FetchSnapshot(const DB::StoragePtr& storage)
{
    return BIND([this, this_ = MakeStrong(this), storage] {
        return Impl_->CreateRequest(storage, Timeout_).FetchSnapshot();
    })
        .AsyncVia(Invoker_)
        .Run();
}

TFuture<std::optional<std::string>> TBrokerMetadataFetcher::FetchTopicId(const DB::StoragePtr& storage)
{
    return BIND([this, this_ = MakeStrong(this), storage] {
        return Impl_->CreateRequest(storage, Timeout_).FetchTopicId();
    })
        .AsyncVia(Invoker_)
        .Run();
}

DB::StoragePtr CreateStorageBrokerTable(
    const DB::StorageID& storageId,
    const DB::ASTCreateQuery& createQuery,
    NObjectClient::TObjectId objectId,
    DB::ContextPtr context)
{
    return CreateStorageBrokerTableImpl(storageId, createQuery, objectId, context, /*request*/ nullptr);
}

void RegisterTableFunctionBrokerTopicRange()
{
    DB::TableFunctionFactory::instance().registerFunction<TBrokerTopicRangeTableFunction>();
}

void RegisterStorageBrokerTopic(DB::StorageFactory& factory)
{
    auto createStorage = [] (const DB::StorageFactory::Arguments& args) -> DB::StoragePtr {
        auto database = DB::DatabaseCatalog::instance().getDatabase(args.table_id.database_name);
        THROW_ERROR_EXCEPTION_IF(!dynamic_cast<TYtDatabaseBase*>(database.get()),
            "Tables with engine %Qv must be created in a CHYT database",
            args.engine_name);
        THROW_ERROR_EXCEPTION_IF(
            !args.query.columns_list || !args.query.columns_list->columns ||
            args.query.select || !args.columns.getDefaults().empty(),
            "Engine %Qv requires explicit column declarations without defaults",
            args.engine_name);
        auto topic = GetBrokerTopicConfigurationOrThrow(args.query, args.columns, args.getLocalContext());
        return std::make_shared<TStorageBrokerTopic>(args.table_id, std::move(topic), args.columns);
    };
    factory.registerStorage(BrokerTopicEngineName, createStorage, {
        .supports_settings = true,
        .has_builtin_setting_fn = IsBrokerTopicSetting,
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
