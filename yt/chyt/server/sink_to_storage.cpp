#include "sink_to_storage.h"

#include "helpers.h"
#include "conversion.h"
#include "config.h"

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/table_client/schemaless_chunk_writer.h>

#include <yt/yt/client/api/transaction.h>
#include <yt/yt/client/table_client/unversioned_writer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <Columns/ColumnNullable.h>

#include <DataTypes/DataTypeFactory.h>

#include <yt/yt/core/misc/statistics.h>
#include <yt/yt/core/misc/statistic_path.h>

#include <yt/yt/core/profiling/timing.h>

namespace NYT::NClickHouseServer {

using namespace NApi;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NConcurrency;
using namespace NLogging;
using namespace NYPath;
using namespace NTransactionClient;
using namespace NStatisticPath;
using namespace NProfiling;

////////////////////////////////////////////////////////////////////////////////

class TSinkToStorageBase
    : public DB::SinkToStorage
{
public:
    TSinkToStorageBase(
        TTableSchemaPtr schema,
        std::vector<DB::DataTypePtr> dataTypes,
        const TConversionSettingsPtr& conversionSettings,
        std::function<void()> onFinished,
        const TLogger& logger,
        TCallback<void(const TStatistics&)> statisticsCallback = {})
        : DB::SinkToStorage(ToHeaderBlock(*schema, conversionSettings))
        , NameTable_(TNameTable::FromSchema(*schema))
        , Logger(logger)
        , Schema_(std::move(schema))
        , DataTypes_(std::move(dataTypes))
        , ColumnIndexToId_(GetColumnIndexToId(NameTable_, Schema_->GetColumnNames()))
        , ConversionSettings_(std::move(conversionSettings))
        , OnFinished_(std::move(onFinished))
        , StatisticsCallback_(std::move(statisticsCallback))
    { }

    void consume(DB::Chunk& chunk) override
    {
        YT_TLOG_TRACE("Writing block")
            .With("RowCount", chunk.getNumRows())
            .With("ColumnCount", chunk.getNumColumns())
            .With("ByteCount", chunk.bytes());
        Statistics_.AddSample("/sink_to_storage/chunk_rows"_SP, chunk.getNumRows());
        Statistics_.AddSample("/sink_to_storage/chunk_bytes"_SP, chunk.bytes());
        Statistics_.AddSample("/sink_to_storage/chunk_columns"_SP, chunk.getNumColumns());

        // TODO(buyval01): refactor ToRowRange to work with chunks to avoid cloning.
        TWallTimer convertationTimer;
        auto block = getHeader().cloneWithColumns(chunk.detachColumns());
        auto rowRange = ToRowRange({block, Schema_}, DataTypes_, ColumnIndexToId_, ConversionSettings_);
        convertationTimer.Stop();
        auto convertationTime = convertationTimer.GetElapsedTime();

        TWallTimer writeTimer;
        DoWriteRows(std::move(rowRange));
        writeTimer.Stop();
        auto writeTime = writeTimer.GetElapsedTime();

        Statistics_.AddSample("/sink_to_storage/write_time"_SP, writeTime);
        Statistics_.AddSample("/sink_to_storage/convertation_time"_SP, convertationTime);
    }

    void WriteStatistics() {
        if (StatisticsCallback_) {
            StatisticsCallback_(Statistics_);
        }
    }

    void onFinish() override
    {
        OnFinished_();
        WriteStatistics();
    }

    ~TSinkToStorageBase()
    {
        WriteStatistics();
    }

protected:
    TNameTablePtr NameTable_;
    TLogger Logger;
    TStatistics Statistics_;

    using THolderPtr = TRefCountedPtr;
    // Holder contains smart pointers to data referred by rows. Rows can be accessed safely as long as holder is alive.
    virtual void DoWriteRows(TSharedRange<TUnversionedRow> rows) = 0;

private:
    TTableSchemaPtr Schema_;
    std::vector<DB::DataTypePtr> DataTypes_;
    std::vector<int> ColumnIndexToId_;
    DB::Block HeaderBlock_;
    TConversionSettingsPtr ConversionSettings_;
    std::function<void()> OnFinished_;
    TCallback<void(const TStatistics&)> StatisticsCallback_;
};

////////////////////////////////////////////////////////////////////////////////

class TSinkToStaticTable
    : public TSinkToStorageBase
{
public:
    TSinkToStaticTable(
        TRichYPath path,
        TTableSchemaPtr schema,
        std::vector<DB::DataTypePtr> dataTypes,
        TTableWriterConfigPtr config,
        TConversionSettingsPtr conversionSettings,
        NNative::IClientPtr client,
        TTransactionId writeTransactionId,
        std::function<void()> onFinished,
        const TLogger& logger,
        TCallback<void(const TStatistics&)> statisticsCallback = {})
        : TSinkToStorageBase(
            std::move(schema),
            std::move(dataTypes),
            std::move(conversionSettings),
            std::move(onFinished),
            logger,
            std::move(statisticsCallback))
    {
        NApi::ITransactionPtr transaction;
        if (writeTransactionId) {
            transaction = client->AttachTransaction(writeTransactionId);
        }

        // TODO(dakovalkov): value statistics and row count are disabled because
        // they are handled inappropriately in 23.1 version.
        // Remove it when all clusters are 23.2+.
        auto options = New<NTableClient::TTableWriterOptions>();
        options->EnableColumnarValueStatistics = false;
        options->EnableRowCountInColumnarStatistics = false;

        Writer_ = WaitFor(CreateSchemalessTableWriter(
            std::move(config),
            std::move(options),
            std::move(path),
            NameTable_,
            std::move(client),
            /*localHostName*/ TString(), // Locality is not important for CHYT.
            std::move(transaction),
            /*writeBlocksOptions*/ {}))
            .ValueOrThrow();
    }

    DB::String getName() const override
    {
        return "SinkToStaticTable";
    }

    void onException(std::exception_ptr /*exception*/) override
    {
        CloseWriter();
    }

    void onFinish() override
    {
        CloseWriter();
        TSinkToStorageBase::onFinish();
    }

private:
    IUnversionedWriterPtr Writer_;
    bool WriterClosed_ = false;

    void DoWriteRows(TSharedRange<TUnversionedRow> rows) override
    {
        if (!Writer_->Write(rows)) {
            WaitFor(Writer_->GetReadyEvent())
                .ThrowOnError();
        }
    }

    void CloseWriter()
    {
        if (WriterClosed_) {
            YT_TLOG_DEBUG("Writer already closed, skipping");
            return;
        }

        YT_TLOG_INFO("Closing writer");
        WriterClosed_ = true;
        WaitFor(Writer_->Close())
            .ThrowOnError();
        YT_TLOG_INFO("Writer closed");
    }
};

////////////////////////////////////////////////////////////////////////////////

class TSinkToDynamicTable
    : public TSinkToStorageBase
{
public:
    TSinkToDynamicTable(
        TRichYPath path,
        TTableSchemaPtr schema,
        std::vector<DB::DataTypePtr> dataTypes,
        TDynamicTableSettingsPtr dynamicTableSettings,
        TConversionSettingsPtr conversionSettings,
        NNative::IClientPtr client,
        ITransactionPtr writeTransaction,
        std::function<void()> onFinished,
        const TLogger& logger,
        TCallback<void(const TStatistics&)> statisticsCallback = {})
        : TSinkToStorageBase(
            std::move(schema),
            std::move(dataTypes),
            std::move(conversionSettings),
            std::move(onFinished),
            logger,
            std::move(statisticsCallback))
        , Path_(std::move(path))
        , DynamicTableSettings_(std::move(dynamicTableSettings))
        , Client_(std::move(client))
        , WriteTransaction_(std::move(writeTransaction))
    { }

    DB::String getName() const override
    {
        return "SinkToDynamicTable";
    }

private:
    TRichYPath Path_;
    TDynamicTableSettingsPtr DynamicTableSettings_;
    NNative::IClientPtr Client_;
    const ITransactionPtr WriteTransaction_;

    void DoWriteRows(TSharedRange<TUnversionedRow> range) override
    {
        if (range.Empty()) {
            return;
        }

        if (WriteTransaction_) {
            WriteTransaction_->WriteRows(Path_.GetPath(), NameTable_, std::move(range));
            return;
        }

        i64 rowCount = range.size();
        int rowsPerWrite = DynamicTableSettings_->MaxRowsPerWrite;
        int writeCount = (rowCount + rowsPerWrite - 1) / rowsPerWrite;

        for (int writeIndex = 0; writeIndex < writeCount; ++writeIndex) {
            int from = writeIndex * rowCount / writeCount;
            int to = (writeIndex + 1) * rowCount / writeCount;
            auto rows = range.Slice(from, to);

            bool isWritten = false;
            std::vector<TError> errors;

            for (int retryIndex = 0; retryIndex <= DynamicTableSettings_->WriteRetryCount; ++retryIndex) {
                if (retryIndex != 0) {
                    NConcurrency::TDelayedExecutor::WaitForDuration(DynamicTableSettings_->WriteRetryBackoff);
                }

                auto error = TryWriteRowRange(rows);
                if (error.IsOK()) {
                    isWritten = true;
                    break;
                }

                YT_TLOG_DEBUG("Error writing row range, backing off")
                    .With("RetryIndex", retryIndex)
                    .With("LowerRowIndex", from)
                    .With("UpperRowIndex", to)
                    .With(error);

                errors.emplace_back(std::move(error));
            }

            if (!isWritten) {
                THROW_ERROR_EXCEPTION("Cannot write rows to dynamic table %Qv: all retries failed", Path_.GetPath())
                    .With(errors);
            }
        }
    }

    TError TryWriteRowRange(TSharedRange<TUnversionedRow> rows)
    {
        TTransactionStartOptions transactionStartOptions {
            .Atomicity = DynamicTableSettings_->TransactionAtomicity,
        };
        auto transactionOrError = WaitFor(
            Client_->StartTransaction(
                ETransactionType::Tablet,
                transactionStartOptions));

        if (!transactionOrError.IsOK()) {
            YT_TLOG_WARNING("Error starting transaction")
                .With(transactionOrError);
            return transactionOrError;
        }
        const auto& transaction = transactionOrError.Value();

        YT_TLOG_DEBUG("Writing rows to table")
            .With("Path", Path_.GetPath())
            .With("RowCount", rows.size())
            .With("TransactionId", transaction->GetId());

        transaction->WriteRows(
            Path_.GetPath(),
            NameTable_,
            rows);

        auto commitResultOrError = WaitFor(transaction->Commit());

        if (commitResultOrError.IsOK()) {
            YT_TLOG_DEBUG("Rows committed")
                .With("RowCount", rows.size())
                .With("TransactionId", transaction->GetId());
        } else {
            YT_TLOG_INFO("Error committing rows")
                .With("RowCount", rows.size())
                .With("TransactionId", transaction->GetId())
                .With(commitResultOrError);
        }

        return commitResultOrError;
    }
};

////////////////////////////////////////////////////////////////////////////////

DB::SinkToStoragePtr CreateSinkToStaticTable(
    TRichYPath path,
    TTableSchemaPtr schema,
    std::vector<DB::DataTypePtr> dataTypes,
    TTableWriterConfigPtr config,
    TConversionSettingsPtr conversionSettings,
    NNative::IClientPtr client,
    NTransactionClient::TTransactionId writeTransactionId,
    std::function<void()> onFinished,
    const TLogger& logger,
    TCallback<void(const TStatistics&)> statisticsCallback)
{
    return std::make_shared<TSinkToStaticTable>(
        std::move(path),
        std::move(schema),
        std::move(dataTypes),
        std::move(config),
        std::move(conversionSettings),
        std::move(client),
        writeTransactionId,
        std::move(onFinished),
        logger,
        std::move(statisticsCallback));
}

////////////////////////////////////////////////////////////////////////////////

DB::SinkToStoragePtr CreateSinkToDynamicTable(
    TRichYPath path,
    TTableSchemaPtr schema,
    std::vector<DB::DataTypePtr> dataTypes,
    TDynamicTableSettingsPtr dynamicTableSettings,
    TConversionSettingsPtr conversionSettings,
    NNative::IClientPtr client,
    ITransactionPtr writeTransaction,
    std::function<void()> onFinished,
    const TLogger& logger,
    TCallback<void(const TStatistics&)> statisticsCallback)
{
    return std::make_shared<TSinkToDynamicTable>(
        std::move(path),
        std::move(schema),
        std::move(dataTypes),
        std::move(dynamicTableSettings),
        std::move(conversionSettings),
        std::move(client),
        std::move(writeTransaction),
        std::move(onFinished),
        logger,
        std::move(statisticsCallback));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
