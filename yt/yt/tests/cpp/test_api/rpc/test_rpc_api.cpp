#include <yt/yt/tests/cpp/test_api/common/modify_rows_test.h>
#include <yt/yt/tests/cpp/test_api/common/queue_test_base.h>

#include <yt/yt/tests/cpp/test_base/api_test_base.h>

#include <yt/yt/client/api/rpc_proxy/transaction_impl.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/formatted_table_reader.h>
#include <yt/yt/client/api/rowset.h>
#include <yt/yt/client/api/transaction.h>
#include <yt/yt/client/api/table_partition_reader.h>
#include <yt/yt/client/api/table_writer.h>

#include <yt/yt/client/api/rpc_proxy/client_impl.h>
#include <yt/yt/client/api/rpc_proxy/config.h>
#include <yt/yt/client/api/rpc_proxy/connection.h>
#include <yt/yt/client/api/rpc_proxy/helpers.h>
#include <yt/yt/client/api/rpc_proxy/row_stream.h>

#include <yt/yt/client/object_client/public.h>
#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/client/formats/format.h>

#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/node.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/library/named_value/named_value.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/api.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/io/memory.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/ipc/api.h>

#include <library/cpp/yson/node/node_io.h>

#include <util/generic/cast.h>

////////////////////////////////////////////////////////////////////////////////

namespace NYT::NCppTests {
namespace {

using namespace NApi;
using namespace NConcurrency;
using namespace NObjectClient;
using namespace NSecurityClient;
using namespace NTableClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

std::optional<std::string> TryGetStickyProxyAddress(const ITransactionPtr& transaction)
{
    return transaction
        ->As<NRpcProxy::TTransaction>()
        ->GetStickyProxyAddress();
}

std::string GetStickyProxyAddress(const ITransactionPtr& transaction)
{
    auto address = TryGetStickyProxyAddress(transaction);
    EXPECT_TRUE(address);
    return *address;
}

////////////////////////////////////////////////////////////////////////////////

class TTransactionTest
    : public TApiTestBase
{ };

TEST_F(TTransactionTest, DuplicateTransactionId)
{
    TTransactionStartOptions options{
        .Id = MakeRandomId(EObjectType::AtomicTabletTransaction, MinValidCellTag)
    };

    auto transaction1 = WaitFor(Client_->StartTransaction(NTransactionClient::ETransactionType::Tablet, options))
        .ValueOrThrow();

    bool found = false;
    // There are several proxies in the environment and
    // the only one of them will return the error,
    // so try start several times to catch it.
    for (int i = 0; i < 32; ++i) {
        auto resultOrError = WaitFor(Client_->StartTransaction(NTransactionClient::ETransactionType::Tablet, options));
        if (resultOrError.IsOK()) {
            auto transaction2 = resultOrError
                .Value();
            EXPECT_FALSE(GetStickyProxyAddress(transaction1) == GetStickyProxyAddress(transaction2));
        } else {
            EXPECT_FALSE(NRpcProxy::IsRetriableError(resultOrError));
            found = true;
        }
    }
    EXPECT_TRUE(found);

    WaitFor(transaction1->Commit())
        .ValueOrThrow();
}

TEST_F(TTransactionTest, StartTimestamp)
{
    auto timestamp = WaitFor(Client_->GetTimestampProvider()->GenerateTimestamps())
        .ValueOrThrow();

    TTransactionStartOptions options{
        .StartTimestamp = timestamp
    };

    auto transaction = WaitFor(Client_->StartTransaction(NTransactionClient::ETransactionType::Tablet, options))
        .ValueOrThrow();

    EXPECT_EQ(timestamp, transaction->GetStartTimestamp());
}

TEST_F(TTransactionTest, TransactionProxyAddress)
{
    // Prepare for tests: discover some proxy address.
    auto proxyAddress = GetStickyProxyAddress(WaitFor(Client_->StartTransaction(
        NTransactionClient::ETransactionType::Tablet))
        .ValueOrThrow());
    // Tablet transaction supports sticky proxy address.
    {
        auto transaction = WaitFor(Client_->StartTransaction(
            NTransactionClient::ETransactionType::Tablet))
            .ValueOrThrow();
        EXPECT_TRUE(TryGetStickyProxyAddress(transaction));
    }
    // Master transaction does not support sticky proxy address.
    {
        auto transaction = WaitFor(Client_->StartTransaction(
            NTransactionClient::ETransactionType::Master))
            .ValueOrThrow();
        EXPECT_FALSE(TryGetStickyProxyAddress(transaction));
    }
    // Attachment to master transaction with specified sticky proxy address is not supported.
    {
        auto transaction = WaitFor(Client_->StartTransaction(
            NTransactionClient::ETransactionType::Master))
            .ValueOrThrow();

        TTransactionAttachOptions attachOptions{.StickyAddress = proxyAddress};
        EXPECT_THROW(Client_->AttachTransaction(transaction->GetId(), attachOptions), TErrorException);

        // Sanity check.
        Client_->AttachTransaction(transaction->GetId());
    }
    // Attached tablet transaction must be recognized as sticky (in particular, must support sticky proxy address)
    // even if sticky address option has been not provided during attachment explicitly.
    {
        auto transaction = WaitFor(Client_->StartTransaction(
            NTransactionClient::ETransactionType::Tablet))
            .ValueOrThrow();
        bool found = false;
        // Try attach several times to choose proper proxy implicitly.
        for (int i = 0; i < 32; ++i) {
            ITransactionPtr transaction2;
            try {
                transaction2 = Client_->AttachTransaction(transaction->GetId());
            } catch (const std::exception&) {
                continue;
            }
            EXPECT_EQ(GetStickyProxyAddress(transaction), GetStickyProxyAddress(transaction2));
            found = true;
        }
        EXPECT_TRUE(found);
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TModifyRowsTest, AttachTabletTransaction)
{
    auto transaction = WaitFor(Client_->StartTransaction(
        NTransactionClient::ETransactionType::Tablet))
        .ValueOrThrow();

    auto proxyAddress = GetStickyProxyAddress(transaction);

    // Sanity check that the environment contains at least two proxies
    // and that the transaction start changes target proxy over time.
    {
        bool foundSecondProxy = false;
        for (int i = 0; i < 32; ++i) {
            auto transaction2 = WaitFor(Client_->StartTransaction(
                NTransactionClient::ETransactionType::Tablet))
                .ValueOrThrow();
            if (GetStickyProxyAddress(transaction2) != proxyAddress) {
                foundSecondProxy = true;
                break;
            }
        }
        EXPECT_TRUE(foundSecondProxy);
    }

    TTransactionAttachOptions attachOptions{.StickyAddress = proxyAddress};

    // Transaction attachment.
    auto transaction2 = Client_->AttachTransaction(
        transaction->GetId(),
        attachOptions);
    EXPECT_EQ(proxyAddress, GetStickyProxyAddress(transaction2));
    EXPECT_EQ(transaction->GetId(), transaction2->GetId());

    auto transaction3 = Client_->AttachTransaction(
        transaction->GetId(),
        attachOptions);
    EXPECT_EQ(proxyAddress, GetStickyProxyAddress(transaction3));
    EXPECT_EQ(transaction->GetId(), transaction3->GetId());

    // Independent writes from several sources.
    std::vector<std::pair<i64, i64>> expectedContent;

    for (int i = 0; i < 10; ++i) {
        WriteSimpleRow(transaction, 0 + i, 10 + i, /*sequenceNumber*/ std::nullopt);
        expectedContent.emplace_back(0 + i, 10 + i);
        WriteSimpleRow(transaction2, 100 + i, 110 + i, /*sequenceNumber*/ std::nullopt);
        expectedContent.emplace_back(100 + i, 110 + i);
    }

    // #FlushModifications as opposed to #Flush does not change the transaction state within RPC proxy
    // allowing to send modifications from the second transaction afterward.
    WaitFor(transaction->As<NRpcProxy::TTransaction>()->FlushModifications())
        .ThrowOnError();

    for (int i = 0; i < 10; ++i) {
        expectedContent.emplace_back(200 + i, 220 + i);
        WriteSimpleRow(transaction2, 200 + i, 220 + i, /*sequenceNumber*/ std::nullopt);
    }

    // Double-flush.
    EXPECT_THROW(WaitFor(transaction->As<NRpcProxy::TTransaction>()->FlushModifications()).ThrowOnError(), TErrorException);

    ValidateTableContent({});

    WaitFor(transaction2->Commit())
        .ValueOrThrow();

    ValidateTableContent(expectedContent);

    // Double-commit.
    WriteSimpleRow(transaction3, 4, 14, /*sequenceNumber*/ std::nullopt);
    EXPECT_THROW(WaitFor(transaction3->Commit()).ValueOrThrow(), TErrorException);
}

TEST_F(TModifyRowsTest, ModificationsFlushedSignal)
{
    auto transaction = WaitFor(Client_->StartTransaction(
        NTransactionClient::ETransactionType::Tablet))
        .ValueOrThrow()
        ->As<NRpcProxy::TTransaction>();

    std::atomic<bool> flushed = false;
    transaction->SubscribeModificationsFlushed(BIND([&] {
        flushed = true;
    }));

    WaitFor(transaction->FlushModifications())
        .ThrowOnError();

    EXPECT_TRUE(flushed.load());
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TModifyRowsTest, Reordering)
{
    const int rowCount = 20;

    for (int i = 0; i < rowCount; ++i) {
        WriteSimpleRow(i, i + 10);
        WriteSimpleRow(i, i + 11);
    }
    SyncCommit();

    std::vector<std::pair<i64, i64>> expected;
    for (int i = 0; i < rowCount; ++i) {
        expected.emplace_back(i, i + 11);
    }
    ValidateTableContent(expected);
}

TEST_F(TModifyRowsTest, IgnoringSeqNumbers)
{
    WriteSimpleRow(0, 10, 4);
    WriteSimpleRow(1, 11, 3);
    WriteSimpleRow(0, 12, 2);
    WriteSimpleRow(1, 13, -1);
    WriteSimpleRow(0, 14);
    WriteSimpleRow(1, 15, 100'500);
    SyncCommit();

    ValidateTableContent({{0, 14}, {1, 15}});
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TModifyRowsTest, MaxAllowedCommitTimestamp)
{
    auto transaction = WaitFor(Client_->StartTransaction(NTransactionClient::ETransactionType::Tablet))
        .ValueOrThrow();
    WriteSimpleRow(transaction, 0, 1, std::nullopt);
    auto generatedTimestamp = WaitFor(Client_->GetTimestampProvider()->GenerateTimestamps())
        .ValueOrThrow();
    TTransactionCommitOptions commitOptions{.MaxAllowedCommitTimestamp = generatedTimestamp};
    EXPECT_ANY_THROW(WaitFor(transaction->Commit(std::move(commitOptions))).ThrowOnError());
}

////////////////////////////////////////////////////////////////////////////////

class TMultiLookupTest
    : public TDynamicTablesTestBase
{
public:
    static void SetUpTestCase()
    {
        auto configPath = TString(std::getenv("YT_DRIVER_CONFIG_PATH"));
        YT_VERIFY(configPath);
        IMapNodePtr config;
        {
            TIFStream configInStream(configPath);
            config = ConvertToNode(&configInStream)->AsMap();
        }
        config->AddChild("enable_multi_lookup", ConvertToNode(true));
        {
            TOFStream configOutStream(configPath);
            configOutStream << ConvertToYsonString(config).ToString() << Endl;
        }

        TDynamicTablesTestBase::SetUpTestCase();

        CreateTable(
            /*tablePath*/ "//tmp/multi_lookup_test",
            /*schema*/ TYsonString(R"([
                {name=k0;type=int64;sort_order=ascending};
                {name=v1;type=int64};
            ])"_sb));
    }

    static void TearDownTestCase()
    {
        TDynamicTablesTestBase::TearDownTestCase();
    }
};

TEST_F(TMultiLookupTest, MultiLookup)
{
    WriteUnversionedRow(
        {"k0", "v1"},
        "<id=0> 0; <id=1> 0;");
    WriteUnversionedRow(
        {"k0", "v1"},
        "<id=0> 1; <id=1> 1;");

    auto key0 = PrepareUnversionedRow(
        {"k0", "v1"},
        "<id=0> 0;");
    auto key1 = PrepareUnversionedRow(
        {"k0", "v1"},
        "<id=0; ts=2> 1;");

    auto test = [&key0, &key1] (
        const TLookupRowsOptions& lookupOptions,
        const TYsonString& yson0,
        const TYsonString& yson1)
    {
        auto results = WaitFor(Client_->MultiLookupRows(
            {
                {
                    .Path = Table_,
                    .NameTable = std::get<1>(key0),
                    .Keys = std::get<0>(key0),
                    .Options = lookupOptions,
                },
                {
                    .Path = Table_,
                    .NameTable = std::get<1>(key1),
                    .Keys = std::get<0>(key1),
                    .Options = lookupOptions,
                },
            },
            TMultiLookupOptions()))
            .ValueOrThrow();

        ASSERT_EQ(2u, results.size());
        const auto& rowset0 = results[0].Rowset;
        const auto& rowset1 = results[1].Rowset;

        ASSERT_EQ(1u, rowset0->GetRows().Size());
        ASSERT_EQ(1u, rowset1->GetRows().Size());

        auto expected = ToString(YsonToSchemalessRow(yson0.AsStringBuf()));
        auto actual = ToString(rowset0->GetRows()[0]);
        EXPECT_EQ(expected, actual);

        expected = ToString(YsonToSchemalessRow(yson1.AsStringBuf()));
        actual = ToString(rowset1->GetRows()[0]);
        EXPECT_EQ(expected, actual);
    };

    TYsonString yson0("<id=0> 0; <id=1> 0;"_sb);
    TYsonString yson1("<id=0> 1; <id=1> 1;"_sb);

    TVersionedReadOptions versionedReadOptions;
    versionedReadOptions.ReadMode = NTableClient::EVersionedIOMode::LatestTimestamp;

    TLookupRowsOptions versionedLookupOptions;
    versionedLookupOptions.VersionedReadOptions = versionedReadOptions;

    auto getTimestamp = [&versionedReadOptions] (int k0) {
        return WaitFor(Client_->SelectRows(
            Format("[$timestamp:v1] from [%v] where k0 = %v", Table_, k0),
            {TSelectRowsOptionsBase{.VersionedReadOptions = versionedReadOptions}}))
            .ValueOrThrow().Rowset->GetRows()[0][0].Data.Uint64;
    };

    auto getYsonWithTimestamp = [&] (const TYsonString& yson, int k0) -> TYsonString {
        return TYsonString(Format("%v<id=2> %vu;", yson, getTimestamp(k0)));
    };

    test(TLookupRowsOptions(), yson0, yson1);
    test(versionedLookupOptions, getYsonWithTimestamp(yson0, 0), getYsonWithTimestamp(yson1, 1));
}

////////////////////////////////////////////////////////////////////////////////

class TClearTmpTestBase
    : public TApiTestBase
{
public:
    static TYPath MakeRandomTmpPath()
    {
        return Format("//tmp/%v", TGuid::Create());
    }

    static void TearDownTestCase()
    {
        while (true) {
            auto error = WaitFor(Client_->RemoveNode(TYPath("//tmp/*")));
            if (error.IsOK()) {
                break;
            }

            if (!error.FindMatching(NCypressClient::EErrorCode::ConcurrentTransactionLockConflict)) {
                THROW_ERROR(error);
            }

            TDelayedExecutor::WaitForDuration(TDuration::Seconds(1));
        }

        TApiTestBase::TearDownTestCase();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TAnyTypeTest
    : public TClearTmpTestBase
{ };

TEST_F(TAnyTypeTest, YsonValidation)
{
    auto test = [&] (const TUnversionedValue& value) {
        auto path = MakeRandomTmpPath();
        TCreateNodeOptions options;
        options.Attributes = NYTree::CreateEphemeralAttributes();
        options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{{"a", EValueType::Any}}));
        options.Force = true;
        WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
            .ThrowOnError();

        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();

        YT_VERIFY(writer->GetNameTable()->GetIdOrRegisterName("a") == 0);

        TUnversionedOwningRow owningRow(TRange(&value, 1));
        std::vector<TUnversionedRow> rows{owningRow};
        YT_VERIFY(writer->Write(rows));
        EXPECT_THROW_WITH_ERROR_CODE(
            WaitFor(writer->Close()).ThrowOnError(),
            NYT::NTableClient::EErrorCode::SchemaViolation);

        auto rowCount = ConvertTo<i64>(WaitFor(Client_->GetNode(path + "/@row_count"))
            .ValueOrThrow());
        EXPECT_EQ(rowCount, 0);
    };

    test(MakeUnversionedAnyValue(""));
    test(MakeUnversionedAnyValue("{foo"));
    test(MakeUnversionedCompositeValue("{foo"));
}

TEST_F(TAnyTypeTest, CompatibleTypes)
{
    auto test = [&] (const TUnversionedValue& value) {
        auto path = MakeRandomTmpPath();
        TCreateNodeOptions options;
        options.Attributes = NYTree::CreateEphemeralAttributes();
        options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{{"a", EValueType::Any}}));
        options.Force = true;
        WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
            .ThrowOnError();

        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();

        YT_VERIFY(writer->GetNameTable()->GetIdOrRegisterName("a") == 0);

        TUnversionedOwningRow owningRow(TRange(&value, 1));
        std::vector<TUnversionedRow> rows{owningRow};
        YT_VERIFY(writer->Write(rows));
        WaitFor(writer->Close())
            .ThrowOnError();

        auto rowCount = ConvertTo<i64>(WaitFor(Client_->GetNode(path + "/@row_count"))
            .ValueOrThrow());
        EXPECT_EQ(rowCount, 1);
    };

    test(MakeUnversionedNullValue());
    test(MakeUnversionedInt64Value(1));
    test(MakeUnversionedUint64Value(1));
    test(MakeUnversionedBooleanValue(false));
    test(MakeUnversionedDoubleValue(4.2));
    test(MakeUnversionedStringValue("hello world!"));
    test(MakeUnversionedAnyValue("42"));
    test(MakeUnversionedCompositeValue("[1; {a=1; b=2}]"));
}

TEST_F(TAnyTypeTest, IncompatibleTypes)
{
    auto test = [&] (const TUnversionedValue& value) {
        auto path = MakeRandomTmpPath();
        TCreateNodeOptions options;
        options.Attributes = NYTree::CreateEphemeralAttributes();
        options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{{"a", EValueType::Any}}));
        options.Force = true;
        WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
            .ThrowOnError();

        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();

        YT_VERIFY(writer->GetNameTable()->GetIdOrRegisterName("a") == 0);

        TUnversionedOwningRow owningRow(TRange(&value, 1));
        std::vector<TUnversionedRow> rows{owningRow};
        YT_VERIFY(writer->Write(rows));
        EXPECT_THROW_WITH_ERROR_CODE(
            WaitFor(writer->Close()).ThrowOnError(),
            NYT::NTableClient::EErrorCode::SchemaViolation);

        auto rowCount = ConvertTo<i64>(WaitFor(Client_->GetNode(path + "/@row_count"))
            .ValueOrThrow());
        EXPECT_EQ(rowCount, 0);
    };

    test(MakeUnversionedSentinelValue(EValueType::Min));
    test(MakeUnversionedSentinelValue(EValueType::Max));
}

////////////////////////////////////////////////////////////////////////////////

class TSkiffTest
    : public TClearTmpTestBase
{ };

TEST_F(TSkiffTest, EmptyTableSkiffReading_YT18817)
{
    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{{"a", EValueType::Int64}}));
    options.Force = true;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    for (int i = 0; i < 100; ++i) {
        auto apiServiceProxy = VerifyDynamicCast<NYT::NApi::NRpcProxy::TClientBase*>(Client_.Get())->CreateApiServiceProxy();
        auto req = apiServiceProxy.ReadTable();

        req->set_desired_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_FORMAT);
        auto format = BuildYsonStringFluently()
            .BeginAttributes()
                .Item("table_skiff_schemas")
                .BeginList()
                    .Item()
                    .BeginMap()
                        .Item("wire_type")
                        .Value("tuple")
                        .Item("children")
                        .BeginList()
                            .Item()
                            .BeginMap()
                                .Item("wire_type")
                                .Value("int64")
                                .Item("name")
                                .Value("a")
                            .EndMap()
                        .EndList()
                    .EndMap()
                .EndList()
            .EndAttributes()
            .Value("skiff");

        req->set_format(ToProto(format));

        ToProto(req->mutable_path(), path);
        auto stream = WaitFor(NRpc::CreateRpcClientInputStream(req))
            .ValueOrThrow();

        stream->ReadAll();
    }
}

TEST_F(TSkiffTest, ErroneousSkiffReading_YTADMINREQ_32428)
{
    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Force = true;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    {
        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();
        auto aColumnId = writer->GetNameTable()->GetIdOrRegisterName("a");

        auto value = MakeUnversionedInt64Value(1, aColumnId);
        TUnversionedOwningRow owningRow(TRange(&value, 1));

        std::vector<TUnversionedRow> rows;
        rows.push_back(owningRow);
        YT_VERIFY(writer->Write(rows));
        WaitFor(writer->Close())
            .ThrowOnError();
    }


    auto apiServiceProxy = VerifyDynamicCast<NYT::NApi::NRpcProxy::TClientBase*>(Client_.Get())->CreateApiServiceProxy();
    auto req = apiServiceProxy.ReadTable();

    req->set_desired_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_FORMAT);
    auto format = BuildYsonStringFluently()
        .BeginAttributes()
            .Item("table_skiff_schemas")
            .BeginList()
                .Item()
                .BeginMap()
                    .Item("wire_type")
                    .Value("tuple")
                    .Item("children")
                    .BeginList()
                        .Item()
                        .BeginMap()
                            .Item("wire_type")
                            .Value("string32")
                            .Item("name")
                            .Value("a")
                        .EndMap()
                    .EndList()
                .EndMap()
            .EndList()
        .EndAttributes()
        .Value("skiff");

    req->set_format(ToProto(format));

    ToProto(req->mutable_path(), path);
    auto stream = WaitFor(NRpc::CreateRpcClientInputStream(req))
        .ValueOrThrow();

    EXPECT_THROW_WITH_SUBSTRING(stream->ReadAll(), "Unexpected type of");
}

////////////////////////////////////////////////////////////////////////////////

class TRpcProxyFormatTest
    : public TClearTmpTestBase
{ };

TEST_F(TRpcProxyFormatTest, FordiddenFormat_YT_20098)
{
    std::string userName = "foo";
    if (!WaitFor(Client_->NodeExists("//sys/users/" + userName)).ValueOrThrow()) {
        TCreateObjectOptions options;
        auto attributes = CreateEphemeralAttributes();
        attributes->Set("name", userName);
        options.Attributes = std::move(attributes);
        WaitFor(Client_->CreateObject(NObjectClient::EObjectType::User, options))
            .ThrowOnError();
    }

    auto clientOptions = TClientOptions::FromUser(userName);
    auto client_ = Connection_->CreateClient(clientOptions);

    WaitFor(Client_->SetNode("//sys/rpc_proxies/@config", TYsonString(TString("{api = {formats = {arrow = {enable = false}}}}"))))
        .ThrowOnError();

    Sleep(TDuration::Seconds(0.5));

    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{{"IntColumn", EValueType::Int64}}));
    options.Attributes->Set("optimize_for", "scan");
    options.Force = true;

    WaitFor(client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    {
        auto writer = WaitFor(client_->CreateTableWriter(path))
            .ValueOrThrow();
        auto columnId = writer->GetNameTable()->GetIdOrRegisterName("IntColumn");

        auto value = MakeUnversionedInt64Value(1, columnId);
        TUnversionedOwningRow owningRow(TRange(&value, 1));

        YT_VERIFY(writer->Write({owningRow}));
        WaitFor(writer->Close())
            .ThrowOnError();
    }

    auto apiServiceProxy = VerifyDynamicCast<NYT::NApi::NRpcProxy::TClientBase*>(client_.Get())->CreateApiServiceProxy();
    auto req = apiServiceProxy.ReadTable();

    req->set_desired_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_FORMAT);
    auto format = BuildYsonStringFluently().Value("arrow");

    req->set_format(ToProto(format));

    ToProto(req->mutable_path(), path);

    EXPECT_THROW_WITH_ERROR_CODE(WaitFor(NRpc::CreateRpcClientInputStream(req))
        .ValueOrThrow(), NYT::NApi::EErrorCode::FormatDisabled);
}

////////////////////////////////////////////////////////////////////////////////

class TArrowTest
    : public TClearTmpTestBase
{
protected:
    static std::shared_ptr<arrow20::RecordBatch> MakeBatch(TStringBuf buf)
    {
        auto buffer = std::make_shared<arrow20::Buffer>(reinterpret_cast<const ui8*>(buf.data()), buf.size());
        arrow20::io::BufferReader bufferReader(buffer);
        auto batchReader = (arrow20::ipc::RecordBatchStreamReader::Open(&bufferReader)).ValueOrDie();
        auto batch = batchReader->Next().ValueOrDie();
        return batch;
    }

    static std::vector<i64> ReadIntegerArray(const std::shared_ptr<arrow20::Array>& array)
    {
        auto int64Array = std::dynamic_pointer_cast<arrow20::Int64Array>(array);
        YT_VERIFY(int64Array);
        return {int64Array->raw_values(), int64Array->raw_values() + int64Array->length()};
    }

    static std::vector<ui32> ReadInterger32Array(const std::shared_ptr<arrow20::Array>& array)
    {
        auto int32Array = std::dynamic_pointer_cast<arrow20::UInt32Array>(array);
        YT_VERIFY(int32Array);
        return {int32Array->raw_values(), int32Array->raw_values() + int32Array->length()};
    }

    static std::vector<std::string> ReadStringArray(const std::shared_ptr<arrow20::Array>& array)
    {
        auto arraySize = array->length();
        auto binArray = std::dynamic_pointer_cast<arrow20::BinaryArray>(array);
        YT_VERIFY(binArray);

        std::vector<std::string> stringArray;
        for (int i = 0; i < arraySize; i++) {
            stringArray.push_back(binArray->GetString(i));
        }
        return stringArray;
    }

    static std::vector<std::string> ReadStringArrayFromDictionaryArray(const std::shared_ptr<arrow20::Array>& array)
    {
        auto dictArray = std::dynamic_pointer_cast<arrow20::DictionaryArray>(array);
        YT_VERIFY(dictArray);

        auto indices = ReadInterger32Array(dictArray->indices());

        // Get values array.
        auto values =  ReadStringArray(dictArray->dictionary());

        std::vector<std::string> result;
        for (auto index : indices) {
            auto value = values[index];
            result.push_back(value);
        }
        return result;
    }

    static std::vector<float> ReadFloatArray(const std::shared_ptr<arrow20::Array>& array)
    {
        auto floatArray = std::dynamic_pointer_cast<arrow20::FloatArray>(array);
        YT_VERIFY(floatArray);
        return  {floatArray->raw_values(), floatArray->raw_values() + array->length()};
    }
};

TEST_F(TArrowTest, YTADMINREQ_33599)
{
    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{{"StringColumn", EValueType::String}}));
    options.Attributes->Set("optimize_for", "scan");
    options.Force = true;
    const int rowCount = 20;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    {
        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();
        auto columnId = writer->GetNameTable()->GetIdOrRegisterName("StringColumn");
        std::vector<TUnversionedRow> rows;
        std::vector<TUnversionedRowBuilder> rowsBuilders(rowCount);

        for (int rowIdx = 0; rowIdx < rowCount; rowIdx++) {
            rowsBuilders[rowIdx].AddValue(MakeUnversionedStringValue("VeryLongString", columnId));
        }

        for (int rowIdx = 0; rowIdx < std::ssize(rowsBuilders); rowIdx++) {
            rows.push_back(rowsBuilders[rowIdx].GetRow());
        }

        YT_VERIFY(writer->Write(rows));
        WaitFor(writer->Close())
            .ThrowOnError();
    }

    auto apiServiceProxy = VerifyDynamicCast<NYT::NApi::NRpcProxy::TClientBase*>(Client_.Get())->CreateApiServiceProxy();
    auto req = apiServiceProxy.ReadTable();

    req->set_desired_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_ARROW);
    req->set_arrow_fallback_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_FORMAT);
    req->set_format("<format=text>yson");

    ToProto(req->mutable_path(), path);
    auto stream = WaitFor(NRpc::CreateRpcClientInputStream(req))
        .ValueOrThrow();

    auto metaRef = WaitFor(stream->Read())
            .ValueOrThrow();

    NRpcProxy::NProto::TRspReadTableMeta meta;
    if (!TryDeserializeProto(&meta, metaRef)) {
        THROW_ERROR_EXCEPTION("Failed to deserialize table reader meta information");
    }

    while (auto block = WaitFor(stream->Read()).ValueOrThrow()) {
        NApi::NRpcProxy::NProto::TRowsetDescriptor descriptor;
        NApi::NRpcProxy::NProto::TRowsetStatistics statistics;
        auto payloadRef = NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(block, &descriptor, &statistics);

        if (descriptor.rowset_format() == NApi::NRpcProxy::NProto::RF_ARROW) {
            auto batch = MakeBatch(payloadRef.ToStringBuf());
            EXPECT_EQ(batch->num_columns(), 1);
            EXPECT_EQ(batch->column_name(0),"StringColumn");
            std::vector<std::string> expectedArray(rowCount, "VeryLongString");
            EXPECT_EQ(ReadStringArrayFromDictionaryArray(batch->column(0)), expectedArray);
        }
    }
}

TEST_F(TArrowTest, ReadWithSystemColumns)
{
    WaitFor(Client_->SetNode("//sys/rpc_proxies/@config", ConvertToYsonString(THashMap<std::string, int>{})))
        .ThrowOnError();

    WaitFor(Client_->SetNode(
        "//sys/rpc_proxies/@config/api",
        ConvertToYsonString(THashMap<std::string, int>{{"read_buffer_row_count", 1}}))).ThrowOnError();

    Sleep(TDuration::Seconds(0.5));

    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{{"IntColumn", EValueType::Int64}}));
    options.Attributes->Set("optimize_for", "scan");
    options.Force = true;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    {
        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();

        auto intColumnId = writer->GetNameTable()->GetIdOrRegisterName("IntColumn");

        int chunkRowCount = 3;
        for (int chunkIdx = 0; chunkIdx < 2; ++chunkIdx) {
            std::vector<TUnversionedRow> rows;
            rows.reserve(chunkRowCount);
            std::vector<TUnversionedRowBuilder> rowsBuilders(chunkRowCount);

            for (int rowIdx = 0; rowIdx < chunkRowCount; rowIdx++) {
                rowsBuilders[rowIdx].AddValue(MakeUnversionedInt64Value(chunkIdx * chunkRowCount + rowIdx, intColumnId));
            }

            for (int rowIdx = 0; rowIdx < std::ssize(rowsBuilders); rowIdx++) {
                rows.push_back(rowsBuilders[rowIdx].GetRow());
            }

            YT_VERIFY(writer->Write(rows));
        }
        WaitFor(writer->Close())
            .ThrowOnError();
    }

    auto apiServiceProxy = VerifyDynamicCast<NYT::NApi::NRpcProxy::TClientBase*>(Client_.Get())->CreateApiServiceProxy();
    auto req = apiServiceProxy.ReadTable();

    req->set_desired_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_ARROW);
    req->set_arrow_fallback_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_FORMAT);
    req->set_format("<format=text>yson");

    // Ask range_index and row_index column.
    req->set_enable_range_index(true);
    req->set_enable_row_index(true);

    ToProto(req->mutable_path(), path);
    auto stream = WaitFor(NRpc::CreateRpcClientInputStream(req))
        .ValueOrThrow();

    auto metaRef = WaitFor(stream->Read())
            .ValueOrThrow();

    NRpcProxy::NProto::TRspReadTableMeta meta;
    if (!TryDeserializeProto(&meta, metaRef)) {
        THROW_ERROR_EXCEPTION("Failed to deserialize table reader meta information");
    }

    if (auto block = WaitFor(stream->Read()).ValueOrThrow()) {
        NApi::NRpcProxy::NProto::TRowsetDescriptor descriptor;
        NApi::NRpcProxy::NProto::TRowsetStatistics statistics;
        auto payloadRef = NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(block, &descriptor, &statistics);

        if (descriptor.rowset_format() == NApi::NRpcProxy::NProto::RF_ARROW) {
            auto batch = MakeBatch(payloadRef.ToStringBuf());
            EXPECT_EQ(batch->num_columns(), 3);
        }
    }
}

TEST_F(TArrowTest, ReadWithoutSystemColumns)
{
    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{{"IntColumn", EValueType::Int64}}));
    options.Attributes->Set("optimize_for", "scan");
    options.Force = true;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    {
        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();
        auto columnId = writer->GetNameTable()->GetIdOrRegisterName("IntColumn");

        auto value = MakeUnversionedInt64Value(1, columnId);
        TUnversionedOwningRow owningRow(TRange(&value, 1));

        YT_VERIFY(writer->Write({owningRow}));
        WaitFor(writer->Close())
            .ThrowOnError();
    }

    auto apiServiceProxy = VerifyDynamicCast<NYT::NApi::NRpcProxy::TClientBase*>(Client_.Get())->CreateApiServiceProxy();
    auto req = apiServiceProxy.ReadTable();

    req->set_desired_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_ARROW);
    req->set_arrow_fallback_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_FORMAT);
    req->set_format("<format=text>yson");

    ToProto(req->mutable_path(), path);
    auto stream = WaitFor(NRpc::CreateRpcClientInputStream(req))
        .ValueOrThrow();

    auto metaRef = WaitFor(stream->Read())
            .ValueOrThrow();

    NRpcProxy::NProto::TRspReadTableMeta meta;
    if (!TryDeserializeProto(&meta, metaRef)) {
        THROW_ERROR_EXCEPTION("Failed to deserialize table reader meta information");
    }

    while (auto block = WaitFor(stream->Read()).ValueOrThrow()) {
        NApi::NRpcProxy::NProto::TRowsetDescriptor descriptor;
        NApi::NRpcProxy::NProto::TRowsetStatistics statistics;
        auto payloadRef = NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(block, &descriptor, &statistics);

        if (descriptor.rowset_format() == NApi::NRpcProxy::NProto::RF_ARROW) {
            auto batch = MakeBatch(payloadRef.ToStringBuf());
            EXPECT_EQ(batch->num_columns(), 1);
            EXPECT_EQ(batch->column_name(0),"IntColumn");
            std::vector<i64> expectedArray(1, 1);
            EXPECT_EQ(ReadIntegerArray(batch->column(0)), expectedArray);
        }
    }
}

TEST_F(TArrowTest, NullColumns)
{
    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{{"NullColumn", ESimpleLogicalValueType::Null}, {"VoidColumn", ESimpleLogicalValueType::Void}}));
    options.Attributes->Set("optimize_for", "scan");
    options.Force = true;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    {
        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();
        auto nullColumnId = writer->GetNameTable()->GetIdOrRegisterName("NullColumn");
        auto nullValue = MakeUnversionedNullValue(nullColumnId);

        auto voidColumnId = writer->GetNameTable()->GetIdOrRegisterName("VoidColumn");
        auto voidValue = MakeUnversionedNullValue(voidColumnId);

        TUnversionedRowBuilder rowBuilder;
        rowBuilder.AddValue(nullValue);
        rowBuilder.AddValue(voidValue);

        YT_VERIFY(writer->Write({rowBuilder.GetRow()}));
        WaitFor(writer->Close())
            .ThrowOnError();
    }

    auto apiServiceProxy = VerifyDynamicCast<NYT::NApi::NRpcProxy::TClientBase*>(Client_.Get())->CreateApiServiceProxy();
    auto req = apiServiceProxy.ReadTable();

    req->set_desired_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_ARROW);
    req->set_arrow_fallback_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_FORMAT);
    req->set_format("<format=text>yson");

    ToProto(req->mutable_path(), path);
    auto stream = WaitFor(NRpc::CreateRpcClientInputStream(req))
        .ValueOrThrow();

    auto metaRef = WaitFor(stream->Read())
            .ValueOrThrow();

    NRpcProxy::NProto::TRspReadTableMeta meta;
    if (!TryDeserializeProto(&meta, metaRef)) {
        THROW_ERROR_EXCEPTION("Failed to deserialize table reader meta information");
    }

    while (auto block = WaitFor(stream->Read()).ValueOrThrow()) {
        NApi::NRpcProxy::NProto::TRowsetDescriptor descriptor;
        NApi::NRpcProxy::NProto::TRowsetStatistics statistics;
        auto payloadRef = NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(block, &descriptor, &statistics);

        if (descriptor.rowset_format() == NApi::NRpcProxy::NProto::RF_ARROW) {
            auto batch = MakeBatch(payloadRef.ToStringBuf());
            EXPECT_EQ(batch->num_columns(), 2);
            EXPECT_EQ(batch->column_name(0),"NullColumn");
            EXPECT_TRUE(std::dynamic_pointer_cast<arrow20::NullArray>(batch->column(0)));

            EXPECT_EQ(batch->column_name(1),"VoidColumn");
            EXPECT_TRUE(std::dynamic_pointer_cast<arrow20::NullArray>(batch->column(1)));
        }
    }
}

TEST_F(TArrowTest, Float)
{
    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{{"FloatColumn", ESimpleLogicalValueType::Float}}));
    options.Attributes->Set("optimize_for", "scan");
    options.Force = true;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    {
         auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();
        auto floatColumnId = writer->GetNameTable()->GetIdOrRegisterName("FloatColumn");
        auto floatValue = MakeUnversionedDoubleValue(3.14, floatColumnId);

        TUnversionedRowBuilder rowBuilder;
        rowBuilder.AddValue(floatValue);

        YT_VERIFY(writer->Write({rowBuilder.GetRow()}));
        WaitFor(writer->Close())
            .ThrowOnError();
    }

    auto apiServiceProxy = VerifyDynamicCast<NYT::NApi::NRpcProxy::TClientBase*>(Client_.Get())->CreateApiServiceProxy();
    auto req = apiServiceProxy.ReadTable();

    req->set_desired_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_ARROW);
    req->set_arrow_fallback_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_FORMAT);
    req->set_format("<format=text>yson");

    ToProto(req->mutable_path(), path);
    auto stream = WaitFor(NRpc::CreateRpcClientInputStream(req))
        .ValueOrThrow();

    auto metaRef = WaitFor(stream->Read())
        .ValueOrThrow();

    NRpcProxy::NProto::TRspReadTableMeta meta;
    if (!TryDeserializeProto(&meta, metaRef)) {
        THROW_ERROR_EXCEPTION("Failed to deserialize table reader meta information");
    }

    while (auto block = WaitFor(stream->Read()).ValueOrThrow()) {
        NApi::NRpcProxy::NProto::TRowsetDescriptor descriptor;
        NApi::NRpcProxy::NProto::TRowsetStatistics statistics;
        auto payloadRef = NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(block, &descriptor, &statistics);

        if (descriptor.rowset_format() == NApi::NRpcProxy::NProto::RF_ARROW) {
            auto batch = MakeBatch(payloadRef.ToStringBuf());
            EXPECT_EQ(batch->num_columns(), 1);
            EXPECT_EQ(batch->column_name(0),"FloatColumn");
            EXPECT_EQ(batch->num_columns(), 1);

            std::vector<float> expectedArray(1, 3.14);
            EXPECT_EQ(ReadFloatArray(batch->column(0)), expectedArray);
        }
    }
}

TEST_F(TArrowTest, ReadTablePathWithSpecifiedColumns)
{
    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{
        {"FloatColumn", ESimpleLogicalValueType::Float},
        {"DoubleColumn", ESimpleLogicalValueType::Double},
    }));
    options.Attributes->Set("optimize_for", "scan");
    options.Force = true;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    {
        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();
        auto floatColumnId = writer->GetNameTable()->GetIdOrRegisterName("FloatColumn");
        auto floatValue = MakeUnversionedDoubleValue(3.14, floatColumnId);

        auto doubleColumnId = writer->GetNameTable()->GetIdOrRegisterName("DoubleColumn");
        auto doubleValue = MakeUnversionedDoubleValue(3.14, doubleColumnId);

        TUnversionedRowBuilder rowBuilder;
        rowBuilder.AddValue(floatValue);
        rowBuilder.AddValue(doubleValue);

        YT_VERIFY(writer->Write({rowBuilder.GetRow()}));
        WaitFor(writer->Close())
            .ThrowOnError();
    }

    auto apiServiceProxy =
        VerifyDynamicCast<NYT::NApi::NRpcProxy::TClientBase*>(Client_.Get())->CreateApiServiceProxy();

    auto req = apiServiceProxy.ReadTable();

    req->set_desired_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_ARROW);
    req->set_arrow_fallback_rowset_format(NRpcProxy::NProto::ERowsetFormat::RF_FORMAT);
    req->set_format("<format=text>yson");

    auto pathWithColumns = TRichYPath(path);
    pathWithColumns.SetColumns({"FloatColumn"});
    ToProto(req->mutable_path(), pathWithColumns);
    auto stream = WaitFor(NRpc::CreateRpcClientInputStream(req))
        .ValueOrThrow();

    auto metaRef = WaitFor(stream->Read())
        .ValueOrThrow();

    NRpcProxy::NProto::TRspReadTableMeta meta;
    if (!TryDeserializeProto(&meta, metaRef)) {
        THROW_ERROR_EXCEPTION("Failed to deserialize table reader meta information");
    }

    while (auto block = WaitFor(stream->Read()).ValueOrThrow()) {
        NApi::NRpcProxy::NProto::TRowsetDescriptor descriptor;
        NApi::NRpcProxy::NProto::TRowsetStatistics statistics;
        auto payloadRef = NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(block, &descriptor, &statistics);

        if (descriptor.rowset_format() == NApi::NRpcProxy::NProto::RF_ARROW) {
            auto batch = MakeBatch(payloadRef.ToStringBuf());
            EXPECT_EQ(batch->num_columns(), 1);
            EXPECT_EQ(batch->column_name(0),"FloatColumn");
            EXPECT_EQ(batch->num_columns(), 1);

            std::vector<float> expectedArray(1, 3.14);
            EXPECT_EQ(ReadFloatArray(batch->column(0)), expectedArray);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

class TPartitionTableTest
    : public TClearTmpTestBase
{ };

class TParametrizedPartitionTableTest
    : public TPartitionTableTest
    , public ::testing::WithParamInterface<bool>
{ };

////////////////////////////////////////////////////////////////////////////////

TEST_P(TParametrizedPartitionTableTest, PartitionTableTest)
{
    const bool fetchCookieNodeDescriptors = GetParam();

    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{
        {"value", ESimpleLogicalValueType::Int64},
    }));
    options.Attributes->Set("optimize_for", "scan");
    options.Force = true;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    std::vector<std::vector<NNamedValue::TNamedValue>> expectedData;
    {
        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();

        std::vector<TUnversionedOwningRow> owningData;
        std::vector<TUnversionedRow> data;
        for (int i = 0; i < 1024; ++i) {
            expectedData.push_back({{"value", i}});
            owningData.push_back(NNamedValue::MakeRow(writer->GetNameTable(), expectedData.back()));
            data.push_back(owningData.back());
        }

        auto written = writer->Write(data);
        ASSERT_TRUE(written);
        WaitFor(writer->Close())
            .ThrowOnError();
    }

    TPartitionTablesOptions partitionTablesOptions;
    partitionTablesOptions.EnableCookies = true;
    partitionTablesOptions.FetchCookieNodeDescriptors = fetchCookieNodeDescriptors;
    partitionTablesOptions.DataWeightPerPartition = 1_MB;
    auto partitions = WaitFor(Client_->PartitionTables({path}, partitionTablesOptions))
        .ValueOrThrow();

    ASSERT_GE(std::ssize(partitions.Partitions), 1);

    auto cookie = partitions.Partitions[0].Cookie;

    auto partitionReader = WaitFor(Client_->CreateTablePartitionReader(cookie))
        .ValueOrThrow();

    std::vector<std::vector<NNamedValue::TNamedValue>> readRows;
    while (auto data = partitionReader->Read()) {
        auto rowRange = data->MaterializeRows();
        for (const auto& row : rowRange) {
            readRows.push_back(NNamedValue::MakeNamedValueList(partitionReader->GetNameTable(), row));
        }

        auto event = partitionReader->GetReadyEvent();
        WaitFor(event)
            .ThrowOnError();
    }

    EXPECT_EQ(expectedData, readRows);
}

INSTANTIATE_TEST_SUITE_P(
    TPartitionTableTestWithFetchNodeDescriptors,
    TParametrizedPartitionTableTest,
    ::testing::Bool());

TEST_F(TPartitionTableTest, PartitionTableColumnFilterTest)
{
    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{
        {"value1", ESimpleLogicalValueType::Int64},
        {"value2", ESimpleLogicalValueType::Int64},
    }));
    options.Force = true;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    std::vector<std::vector<NNamedValue::TNamedValue>> expectedData;
    {
        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();

        std::vector<TUnversionedOwningRow> owningData;
        std::vector<TUnversionedRow> data;
        for (int i = 0; i < 1024; ++i) {
            expectedData.push_back({{"value1", i}});
            owningData.push_back(NNamedValue::MakeRow(writer->GetNameTable(), {{"value1", i}, {"value2", i}}));
            data.push_back(owningData.back());
        }

        auto written = writer->Write(data);
        ASSERT_TRUE(written);
        WaitFor(writer->Close())
            .ThrowOnError();
    }

    TPartitionTablesOptions partitionTablesOptions;
    partitionTablesOptions.EnableCookies = true;
    partitionTablesOptions.DataWeightPerPartition = 1_MB;
    auto columnedPath = TRichYPath(path);
    columnedPath.SetColumns({"value1"});
    auto partitions = WaitFor(Client_->PartitionTables({columnedPath}, partitionTablesOptions))
        .ValueOrThrow();

    ASSERT_GE(std::ssize(partitions.Partitions), 1);

    auto cookie = partitions.Partitions[0].Cookie;

    auto partitionReader = WaitFor(Client_->CreateTablePartitionReader(cookie))
        .ValueOrThrow();

    std::vector<std::vector<NNamedValue::TNamedValue>> readRows;
    while (auto data = partitionReader->Read()) {
        auto rowRange = data->MaterializeRows();
        for (const auto& row : rowRange) {
            readRows.push_back(NNamedValue::MakeNamedValueList(partitionReader->GetNameTable(), row));
        }

        auto event = partitionReader->GetReadyEvent();
        WaitFor(event)
            .ThrowOnError();
    }

    EXPECT_EQ(expectedData, readRows);
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TPartitionTableTest, GetColumnarStatisticsInvalidYPath)
{
    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{
        {"value1", ESimpleLogicalValueType::Int64},
    }));

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(Client_->GetColumnarStatistics({TRichYPath(std::move(path))}))
            .ValueOrThrow(),
        "Received YPath without column selectors");
}

////////////////////////////////////////////////////////////////////////////////

class TFormatReaderTest
    : public TClearTmpTestBase
{ };

TEST_F(TFormatReaderTest, FormattedTableTest)
{
    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{
        {"value", ESimpleLogicalValueType::Int64},
    }));
    options.Attributes->Set("optimize_for", "scan");
    options.Force = true;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    std::vector<std::vector<NNamedValue::TNamedValue>> expectedData;
    {
        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();

        std::vector<TUnversionedOwningRow> owningData;
        std::vector<TUnversionedRow> data;
        for (int i = 0; i < 10; ++i) {
            expectedData.push_back({{"value", i}});
            owningData.push_back(NNamedValue::MakeRow(writer->GetNameTable(), expectedData.back()));
            data.push_back(owningData.back());
        }

        auto written = writer->Write(data);
        ASSERT_TRUE(written);
        WaitFor(writer->Close())
            .ThrowOnError();
    }

    auto format = ConvertToYsonString(NFormats::EFormatType::Yson);
    auto formatStream = WaitFor(Client_->CreateFormattedTableReader(path, format))
        .ValueOrThrow();

    auto data = formatStream->ReadAll();

    auto statistics = formatStream->GetTimingStatistics();
    ASSERT_TRUE(statistics.DataReadTiming);
    EXPECT_EQ(statistics.DataReadTiming->GetTotalTime(), statistics.TotalTime);
    EXPECT_TRUE(statistics.Remote);
    EXPECT_FALSE(statistics.DecodeTime);

    auto dataList = ConvertToNode(TYsonString(data.ToStringBuf(), EYsonType::ListFragment))->AsList();
    EXPECT_EQ(dataList->GetChildCount(), 10);

    for (int i = 0; i < 10; ++i) {
        auto row = dataList->GetChildOrThrow(i)->AsMap();
        EXPECT_EQ(row->GetChildValueOrThrow<i64>("value"), i);
    }
}

TEST_F(TFormatReaderTest, FormattedPartitionTableTest)
{
    auto path = MakeRandomTmpPath();
    TCreateNodeOptions options;
    options.Attributes = NYTree::CreateEphemeralAttributes();
    options.Attributes->Set("schema", New<TTableSchema>(std::vector<TColumnSchema>{
        {"value", ESimpleLogicalValueType::Int64},
    }));
    options.Attributes->Set("optimize_for", "scan");
    options.Force = true;

    WaitFor(Client_->CreateNode(path, EObjectType::Table, options))
        .ThrowOnError();

    std::vector<std::vector<NNamedValue::TNamedValue>> expectedData;
    {
        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();

        std::vector<TUnversionedOwningRow> owningData;
        std::vector<TUnversionedRow> data;
        for (int i = 0; i < 10; ++i) {
            expectedData.push_back({{"value", i}});
            owningData.push_back(NNamedValue::MakeRow(writer->GetNameTable(), expectedData.back()));
            data.push_back(owningData.back());
        }

        auto written = writer->Write(data);
        ASSERT_TRUE(written);
        WaitFor(writer->Close())
            .ThrowOnError();
    }

    TPartitionTablesOptions partitionTablesOptions;
    partitionTablesOptions.EnableCookies = true;
    partitionTablesOptions.DataWeightPerPartition = 1_MB;
    auto partitions = WaitFor(Client_->PartitionTables({path}, partitionTablesOptions))
        .ValueOrThrow();

    ASSERT_GE(std::ssize(partitions.Partitions), 1);

    auto cookie = partitions.Partitions[0].Cookie;

    auto format = ConvertToYsonString(NFormats::EFormatType::Yson);
    auto formatStream = WaitFor(Client_->CreateFormattedTablePartitionReader(cookie, format))
        .ValueOrThrow();

    auto data = formatStream->ReadAll();

    auto statistics = formatStream->GetTimingStatistics();
    ASSERT_TRUE(statistics.DataReadTiming);
    EXPECT_EQ(statistics.DataReadTiming->GetTotalTime(), statistics.TotalTime);
    EXPECT_FALSE(statistics.Remote);
    EXPECT_FALSE(statistics.DecodeTime);

    auto dataList = ConvertToNode(TYsonString(data.ToStringBuf(), EYsonType::ListFragment))->AsList();
    EXPECT_EQ(dataList->GetChildCount(), 10);

    for (int i = 0; i < 10; ++i) {
        auto row = dataList->GetChildOrThrow(i)->AsMap();
        EXPECT_EQ(row->GetChildValueOrThrow<i64>("value"), i);
    }
}

////////////////////////////////////////////////////////////////////////////////

using TPushQueueProducerTest = TQueueTestBase;

TEST_F(TPushQueueProducerTest, FormatSimple)
{
    TRichYPath producerPath("//tmp/producer_format_simple");
    TRichYPath queuePath("//tmp/queue_format_simple");

    CreateQueueProducer(producerPath);

    auto queueAttributes = CreateEphemeralAttributes();
    auto queue = New<TDynamicTable>(
        queuePath,
        New<TTableSchema>(std::vector<TColumnSchema>{
            TColumnSchema("a", EValueType::Uint64),
            TColumnSchema("b", EValueType::String),
        }),
        queueAttributes);

    NQueueClient::TQueueProducerSessionId sessionId{"session_1"};
    NQueueClient::TQueueProducerEpoch epoch{0};

    NApi::TCreateQueueProducerSessionOptions sessionOptions;
    sessionOptions.MutationId = NRpc::GenerateMutationId();
    auto sessionResult = WaitFor(Client_->CreateQueueProducerSession(
        producerPath,
        queuePath,
        sessionId,
        sessionOptions))
        .ValueOrThrow();
    ASSERT_EQ(sessionResult.Epoch.Underlying(), 0);

    // Retry with the same mutation id, epoch should not be incremented.
    sessionResult = WaitFor(Client_->CreateQueueProducerSession(
        producerPath,
        queuePath,
        sessionId,
        sessionOptions))
        .ValueOrThrow();
    ASSERT_EQ(sessionResult.Epoch.Underlying(), 0);

    auto transaction = WaitFor(Client_->StartTransaction(NTransactionClient::ETransactionType::Tablet))
        .ValueOrThrow();

    int rowCount = 10;
    auto rowsYson = BuildYsonStringFluently<EYsonType::ListFragment>()
        .DoFor(0, rowCount, [] (TFluentList fluent, int rowIndex) {
            fluent.Item()
                .BeginMap()
                    .Item("a").Value<ui64>(rowIndex)
                    .Item("b").Value(ToString(rowIndex * rowIndex))
                .EndMap();
        })
        .Finish()
        .ToSharedRef();

    auto* client = VerifyDynamicCast<NYT::NApi::NRpcProxy::TClientBase*>(Client_.Get());
    auto connection = DynamicPointerCast<NRpcProxy::TConnection>(client->GetConnection());
    auto stickyChannel = connection->CreateChannelByAddress(GetStickyProxyAddress(transaction));
    auto apiServiceProxy = client->CreateApiServiceProxy(std::move(stickyChannel));
    auto req = apiServiceProxy.PushQueueProducer();

    req->set_sequence_number(0);
    req->set_require_sync_replica(true);
    ToProto(req->mutable_transaction_id(), transaction->GetId());
    ToProto(req->mutable_producer_path(), producerPath);
    ToProto(req->mutable_queue_path(), queuePath);
    ToProto(req->mutable_session_id(), sessionId);
    req->set_epoch(epoch.Underlying());

    auto* rowsetDescriptor = req->mutable_rowset_descriptor();
    rowsetDescriptor->set_wire_format_version(NApi::NRpcProxy::CurrentWireFormatVersion);
    rowsetDescriptor->set_rowset_kind(NApi::NRpcProxy::NProto::RK_UNVERSIONED);
    rowsetDescriptor->set_rowset_format(NApi::NRpcProxy::NProto::RF_FORMAT);

    req->set_format("<format=text>yson");
    req->Attachments() = {rowsYson};

    auto result = WaitFor(req->Invoke())
        .ValueOrThrow();
    ASSERT_EQ(result->last_sequence_number(), rowCount - 1);

    WaitFor(transaction->Commit())
        .ThrowOnError();

    auto allRowsResult = WaitFor(Client_->SelectRows(Format("* from [%v]", queuePath)))
        .ValueOrThrow();

    ASSERT_EQ(std::ssize(allRowsResult.Rowset->GetRows()), rowCount);

    auto sessionRowsResult = WaitFor(Client_->SelectRows(Format("queue_cluster, queue_path, session_id, sequence_number, epoch from [%v]", producerPath)))
        .ValueOrThrow();
    auto sessionRows = sessionRowsResult.Rowset->GetRows();

    auto actualSessionRow = ToString(sessionRows[0]);
    auto expectedSessionRow = ToString(YsonToSchemalessRow(Format(
        "<id=0> \"primary\"; <id=1> \"%v\"; <id=2> session_1; <id=3> %v; <id=4> 0;",
        queuePath,
        rowCount - 1)));

    ASSERT_EQ(actualSessionRow, expectedSessionRow);
}

TEST_F(TPushQueueProducerTest, FormatSystemColumns)
{
    TRichYPath producerPath("//tmp/producer_format_system_columns");
    TRichYPath queuePath("//tmp/queue_format_system_columns");

    CreateQueueProducer(producerPath);

    auto queueAttributes = CreateEphemeralAttributes();
    queueAttributes->Set("tablet_count", 2);
    auto queue = New<TDynamicTable>(
        queuePath,
        New<TTableSchema>(std::vector<TColumnSchema>{
            TColumnSchema("a", EValueType::String),
        }),
        queueAttributes);

    NQueueClient::TQueueProducerSessionId sessionId{"session_1"};
    NQueueClient::TQueueProducerEpoch epoch{0};

    NApi::TCreateQueueProducerSessionOptions sessionOptions;
    sessionOptions.MutationId = NRpc::GenerateMutationId();
    auto sessionResult = WaitFor(Client_->CreateQueueProducerSession(
        producerPath,
        queuePath,
        sessionId,
        sessionOptions))
        .ValueOrThrow();
    ASSERT_EQ(sessionResult.Epoch.Underlying(), 0);

    auto transaction = WaitFor(Client_->StartTransaction(NTransactionClient::ETransactionType::Tablet))
        .ValueOrThrow();

    auto rowsYson = BuildYsonStringFluently<EYsonType::ListFragment>()
        .Item().BeginMap()
            .Item("a").Value("row1")
            .Item("$tablet_index").Value(0)
            .Item("$sequence_number").Value(0)
        .EndMap()
        .Item().BeginMap()
            .Item("a").Value("row2")
            .Item("$tablet_index").Value(1)
            .Item("$sequence_number").Value(2)
        .EndMap()
        .Finish()
        .ToSharedRef();

    auto* client = VerifyDynamicCast<NYT::NApi::NRpcProxy::TClientBase*>(Client_.Get());
    auto connection = DynamicPointerCast<NRpcProxy::TConnection>(client->GetConnection());
    auto stickyChannel = connection->CreateChannelByAddress(GetStickyProxyAddress(transaction));
    auto apiServiceProxy = client->CreateApiServiceProxy(std::move(stickyChannel));
    auto req = apiServiceProxy.PushQueueProducer();

    req->set_require_sync_replica(true);
    ToProto(req->mutable_transaction_id(), transaction->GetId());
    ToProto(req->mutable_producer_path(), producerPath);
    ToProto(req->mutable_queue_path(), queuePath);
    ToProto(req->mutable_session_id(), sessionId);
    req->set_epoch(epoch.Underlying());

    auto* rowsetDescriptor = req->mutable_rowset_descriptor();
    rowsetDescriptor->set_wire_format_version(NApi::NRpcProxy::CurrentWireFormatVersion);
    rowsetDescriptor->set_rowset_kind(NApi::NRpcProxy::NProto::RK_UNVERSIONED);
    rowsetDescriptor->set_rowset_format(NApi::NRpcProxy::NProto::RF_FORMAT);

    req->set_format("<format=text>yson");
    req->Attachments() = {rowsYson};

    auto result = WaitFor(req->Invoke())
        .ValueOrThrow();
    ASSERT_EQ(result->last_sequence_number(), 2);
    ASSERT_EQ(result->skipped_row_count(), 0);

    WaitFor(transaction->Commit())
        .ThrowOnError();

    auto rows = WaitFor(Client_->SelectRows(Format("* from [%v] where [$tablet_index] = 0", queuePath)))
        .ValueOrThrow();
    ASSERT_EQ(std::ssize(rows.Rowset->GetRows()), 1);
    ASSERT_EQ(rows.Rowset->GetRows()[0][2].AsStringBuf(), "row1");

    rows = WaitFor(Client_->SelectRows(Format("* from [%v] where [$tablet_index] = 1", queuePath)))
        .ValueOrThrow();
    ASSERT_EQ(std::ssize(rows.Rowset->GetRows()), 1);
    ASSERT_EQ(rows.Rowset->GetRows()[0][2].AsStringBuf(), "row2");
}

////////////////////////////////////////////////////////////////////////////////

class TMutationIdTest
    : public TApiTestBase
{ };

TEST_F(TMutationIdTest, Commit)
{
    auto tx = WaitFor(Client_->StartTransaction(NTransactionClient::ETransactionType::Master))
        .ValueOrThrow();

    auto txId = tx->GetId();

    auto mutationId = TGuid::Create();
    auto commit = [&] (bool retry) {
        TTransactionCommitOptions options;
        options.MutationId = mutationId;
        options.Retry = retry;
        auto attached = Client_->AttachTransaction(txId);
        WaitFor(attached->Commit(options))
            .ThrowOnError();
    };
    EXPECT_NO_THROW(commit(false));
    // Second commit with same mutationId doesn't throw
    EXPECT_NO_THROW(commit(true));
}

////////////////////////////////////////////////////////////////////////////////

class TTableReaderTimingStatisticsTest
    : public TClearTmpTestBase
{
protected:
    static TRichYPath CreateTable(int rowCount, int valueSize)
    {
        TRichYPath path(MakeRandomTmpPath());
        WaitFor(Client_->CreateNode(path.GetPath(), EObjectType::Table))
            .ThrowOnError();

        auto writer = WaitFor(Client_->CreateTableWriter(path))
            .ValueOrThrow();
        auto valueId = writer->GetNameTable()->GetIdOrRegisterName("value");
        auto value = std::string(valueSize, 'x');

        auto rowBuffer = New<TRowBuffer>();
        constexpr int RowsPerWrite = 1000;
        for (int startIndex = 0; startIndex < rowCount; startIndex += RowsPerWrite) {
            rowBuffer->Clear();
            std::vector<TUnversionedRow> rows;
            for (int index = startIndex; index < std::min(rowCount, startIndex + RowsPerWrite); ++index) {
                TUnversionedOwningRowBuilder builder;
                builder.AddValue(MakeUnversionedStringValue(value, valueId));
                rows.push_back(rowBuffer->CaptureRow(builder.FinishRow().Get()));
            }
            if (!writer->Write(TRange<TUnversionedRow>(rows))) {
                WaitFor(writer->GetReadyEvent())
                    .ThrowOnError();
            }
        }
        WaitFor(writer->Close())
            .ThrowOnError();

        return path;
    }

    static void ReadAll(const ITableReaderPtr& reader, TDuration sleepAfterFirstBatch = TDuration::Zero())
    {
        bool firstBatch = true;
        while (auto batch = reader->Read()) {
            if (batch->IsEmpty()) {
                WaitFor(reader->GetReadyEvent())
                    .ThrowOnError();
                continue;
            }
            if (firstBatch) {
                firstBatch = false;
                Sleep(sleepAfterFirstBatch);
            }
        }
    }
};

TEST_F(TTableReaderTimingStatisticsTest, RemoteStatistics)
{
    auto path = CreateTable(/*rowCount*/ 10'000, /*valueSize*/ 10);

    auto reader = WaitFor(Client_->CreateTableReader(path))
        .ValueOrThrow();
    ReadAll(reader);

    auto statistics = reader->GetTimingStatistics();
    ASSERT_TRUE(statistics.DataReadTiming.has_value());
    ASSERT_TRUE(statistics.DecodeTime.has_value());
    ASSERT_TRUE(statistics.Remote.has_value());
    EXPECT_FALSE(statistics.MasterFetchTime.has_value());

    const auto& remote = *statistics.Remote;
    ASSERT_TRUE(remote.MasterFetchTime.has_value());
    ASSERT_TRUE(remote.DataReadTiming.has_value());
    EXPECT_GT(*remote.MasterFetchTime, TDuration::Zero());
    EXPECT_GT(remote.DataReadTiming->ReadTime, TDuration::Zero());
    EXPECT_GE(remote.TotalTime, *remote.MasterFetchTime + remote.DataReadTiming->GetTotalTime());
    EXPECT_GE(statistics.TotalTime, remote.TotalTime);
    EXPECT_GE(
        statistics.TotalTime,
        statistics.DataReadTiming->WaitTime + statistics.DataReadTiming->ReadTime + statistics.DataReadTiming->IdleTime);
}

TEST_F(TTableReaderTimingStatisticsTest, WriteStall)
{
    // The table is larger than the default streaming window, so a slow client stalls the proxy.
    auto path = CreateTable(/*rowCount*/ 24'000, /*valueSize*/ 1000);

    auto reader = WaitFor(Client_->CreateTableReader(path))
        .ValueOrThrow();
    ReadAll(reader, /*sleepAfterFirstBatch*/ TDuration::Seconds(1));

    auto statistics = reader->GetTimingStatistics();
    ASSERT_TRUE(statistics.Remote.has_value());
    EXPECT_GT(statistics.Remote->WriteStallTime, TDuration::Zero());
    EXPECT_GE(statistics.DataReadTiming->IdleTime, TDuration::MilliSeconds(500));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NCppTests
