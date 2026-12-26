#include "yt_wrapper.h"
#include "local_job_proxy.h"

#include <yt/yt/client/api/file_reader.h>

#include <yt/yt/client/unittests/mock/client.h>
#include <yt/yt/client/unittests/mock/connection.h>

#include <yt/yt/core/actions/invoker_util.h>

#include <contrib/ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/digest/md5/md5.h>

#include <library/cpp/testing/gmock_in_unittest/gmock.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/file.h>

#include <util/string/builder.h>

#include <util/system/file.h>
#include <util/system/tempfile.h>

#include <iterator>

namespace NYql {
namespace {

class TMockFileReader
    : public NYT::NApi::IFileReader
{
public:
    MOCK_METHOD(NYT::TFuture<NYT::TSharedRef>, Read, (), (override));
    MOCK_METHOD(NYT::NObjectClient::TObjectId, GetId, (), (const, override));
    MOCK_METHOD(NYT::NHydra::TRevision, GetRevision, (), (const, override));
};

NYT::TErrorOr<void> DownloadFile(const TString& path, const TString& data, const TString& expectedMd5)
{
    using namespace NActors;
    using NYT::MakeFuture;
    using NYT::TSharedRef;
    using testing::_;
    using testing::Return;

    auto reader = NYT::New<TMockFileReader>();
    EXPECT_CALL(*reader, Read())
        .WillOnce(Return(MakeFuture(TSharedRef::FromString(data.substr(0, 1)))))
        .WillOnce(Return(MakeFuture(TSharedRef::FromString(data.substr(1)))))
        .WillOnce(Return(MakeFuture(TSharedRef{})));

    auto connection = NYT::New<NYT::NApi::TMockConnection>();
    EXPECT_CALL(*connection, GetInvoker()).WillRepeatedly(Return(NYT::GetSyncInvoker()));
    auto client = NYT::New<NYT::NApi::TMockClient>();
    EXPECT_CALL(*client, GetConnection()).WillRepeatedly(Return(connection));
    NYT::NYson::TYsonString attributes(::TStringBuilder() << "{md5=\"" << expectedMd5
        << "\";uncompressed_data_size=" << data.size() << ";}");
    EXPECT_CALL(*client, GetNode(_, _)).WillOnce(Return(MakeFuture(attributes)));
    EXPECT_CALL(*client, CreateFileReader(_, _)).WillOnce(Return(MakeFuture(NYT::NApi::IFileReaderPtr(reader))));

    TTestActorRuntimeBase runtime;
    runtime.Initialize();
    const auto sender = runtime.AllocateEdgeActor();
    const auto wrapper = runtime.Register(CreateYtWrapper(client, "local"));
    runtime.Send(new IEventHandle(wrapper, sender, new TEvReadFile(
        NYT::NYPath::TYPath("//input"),
        path,
        NYT::NApi::TFileReaderOptions{})));
    const auto response = runtime.GrabEdgeEvent<TEvReadFileResponse>(sender, TDuration::Seconds(5));
    UNIT_ASSERT(response);
    return std::get<0>(*response->Get());
}

Y_UNIT_TEST_SUITE(TYtWrapperTest) {
    Y_UNIT_TEST(DownloadChecksumsBinaryContent)
    {
        TTempFileHandle file;
        TString data(256, '\0');
        for (ssize_t i = 0; i < std::ssize(data); ++i) {
            data[i] = static_cast<char>(i % 251);
        }

        const auto result = DownloadFile(file.GetName(), data, ::MD5::Calc(data));
        UNIT_ASSERT_C(result.IsOK(), ToString(result));
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(file.GetName()).ReadAll(), data);
    }

    Y_UNIT_TEST(DownloadRejectsChecksumMismatch)
    {
        TTempFileHandle file;
        const auto result = DownloadFile(file.GetName(), "abd", ::MD5::Calc("abc"));
        UNIT_ASSERT(!result.IsOK());
        UNIT_ASSERT_STRING_CONTAINS(ToString(result), "md5 mismatch");
    }

    Y_UNIT_TEST(ResourceDownloadProxyRequiresItsOwnFlagAndSocket) {
        NProto::TDqConfig::TYtBackend backend;
        for (const TString clusterAddress : {"my_great_proxy_address1", "my_great_proxy_address2"}) {
            for (const bool tables : {false, true}) {
                backend.SetUseLocalJobProxyForTableReads(tables);
                backend.SetUseLocalJobProxyForResourceDownloads(false);
                backend.SetProxyAddress(clusterAddress);
                UNIT_ASSERT(GetResourceDownloadProxySocket(backend, "my_great_proxy_address1", "/slot/proxy.sock").empty());
                backend.SetUseLocalJobProxyForResourceDownloads(true);
                UNIT_ASSERT_VALUES_EQUAL(GetResourceDownloadProxySocket(backend, "my_great_proxy_address1", "/slot/proxy.sock"), clusterAddress == "my_great_proxy_address1" ? "/slot/proxy.sock" : "");
                UNIT_ASSERT(GetResourceDownloadProxySocket(backend, "my_great_proxy_address1", {}).empty());
            }
        }
    }

    Y_UNIT_TEST(ComputesFileMd5WithoutHint)
    {
        TTempFileHandle file;
        {
            TFileOutput output(file.GetName());
            output << "abc";
        }

        const auto result = ComputeFileMd5(
            TFile(file.GetName(), OpenExisting | RdOnly),
            /*contentMd5*/ {});

        UNIT_ASSERT_VALUES_EQUAL(result.Digest, "900150983cd24fb0d6963f7d28e17f72");
        UNIT_ASSERT(!result.ContentMd5Matches.Defined());
    }

    Y_UNIT_TEST(ValidatesFileMd5Hint)
    {
        TTempFileHandle file;
        {
            TFileOutput output(file.GetName());
            output << "abc";
        }

        const auto matchingResult = ComputeFileMd5(
            TFile(file.GetName(), OpenExisting | RdOnly),
            "900150983cd24fb0d6963f7d28e17f72");
        const auto mismatchingResult = ComputeFileMd5(
            TFile(file.GetName(), OpenExisting | RdOnly),
            "900150983CD24FB0D6963F7D28E17F72");

        UNIT_ASSERT_VALUES_EQUAL(matchingResult.Digest, "900150983cd24fb0d6963f7d28e17f72");
        UNIT_ASSERT(matchingResult.ContentMd5Matches.Defined());
        UNIT_ASSERT(*matchingResult.ContentMd5Matches);
        UNIT_ASSERT_VALUES_EQUAL(mismatchingResult.Digest, "900150983cd24fb0d6963f7d28e17f72");
        UNIT_ASSERT(mismatchingResult.ContentMd5Matches.Defined());
        UNIT_ASSERT(!*mismatchingResult.ContentMd5Matches);
    }
}

} // namespace
} // namespace NYql
