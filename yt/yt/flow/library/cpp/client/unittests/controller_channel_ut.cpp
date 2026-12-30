#include <yt/yt/flow/library/cpp/client/controller_channel.h>

#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/bus/tcp/config.h>

#include <yt/yt/core/crypto/config.h>

#include <yt/yt/core/rpc/channel.h>

#include <yt/yt/core/test_framework/framework.h>

#include <array>
#include <barrier>
#include <thread>
#include <vector>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

class TControllerChannelCacheTest
    : public ::testing::Test
{
protected:
    const NBus::NTcp::TBusConfigPtr Config_ = New<NBus::NTcp::TBusConfig>();
    const TControllerChannelCachePtr Cache_ = New<TControllerChannelCache>(
        TDuration::Minutes(5),
        GetSyncInvoker(),
        GetNullMemoryUsageTracker());

    NRpc::IChannelPtr GetChannel(
        std::optional<std::string> certificatePem = std::nullopt,
        TDuration idleChannelTtl = TDuration::Minutes(5))
    {
        return Cache_->GetChannel("localhost:12345", certificatePem, Config_, idleChannelTtl);
    }

    void ConfigureTrust()
    {
        Config_->EncryptionMode = NBus::EEncryptionMode::Required;
        Config_->VerificationMode = NBus::EVerificationMode::Full;
        Config_->CertificateAuthority = New<NCrypto::TPemBlobConfig>();
        Config_->CertificateAuthority->Value = "configured-ca";
        Config_->PeerAlternativeHostName = "proxy.example.org";
        Config_->SslConfigurationCommands = {
            NCrypto::TSslContextCommand::Create("VerifyCAFile", "cluster-ca.pem"),
            NCrypto::TSslContextCommand::Create("vErIfYcApAtH", "/cluster-ca"),
            NCrypto::TSslContextCommand::Create("VERIFYCASTORE", "file:/cluster-ca.pem"),
            NCrypto::TSslContextCommand::Create("MinProtocol", "TLSv1.2"),
        };
    }
};

TEST_F(TControllerChannelCacheTest, ReusesChannel)
{
    auto channel = GetChannel("certificate");
    EXPECT_EQ(channel, GetChannel("certificate"));
}

TEST_F(TControllerChannelCacheTest, ReplacesChannelAfterCertificateChange)
{
    auto first = GetChannel("first-certificate");
    auto second = GetChannel("second-certificate");
    EXPECT_NE(first, second);
    EXPECT_EQ(first, GetChannel("first-certificate"));
    EXPECT_NE(second, GetChannel());
}

TEST_F(TControllerChannelCacheTest, SeparatesAddresses)
{
    auto first = GetChannel();
    auto second = Cache_->GetChannel("localhost:23456", std::nullopt, Config_, TDuration::Minutes(5));
    EXPECT_NE(first, second);
}

TEST_F(TControllerChannelCacheTest, PreservesConfiguredTrustWithoutCertificate)
{
    ConfigureTrust();
    auto config = CreateControllerChannelConfig("localhost:12345", std::nullopt, Config_);
    ASSERT_TRUE(config->CertificateAuthority);
    EXPECT_EQ(config->CertificateAuthority->Value, Config_->CertificateAuthority->Value);
    EXPECT_EQ(config->PeerAlternativeHostName, Config_->PeerAlternativeHostName);
    EXPECT_EQ(config->EncryptionMode, Config_->EncryptionMode);
    EXPECT_EQ(config->VerificationMode, Config_->VerificationMode);
}

TEST_F(TControllerChannelCacheTest, PinsCertificateWithoutChangingEncryptionOrVerification)
{
    ConfigureTrust();
    auto config = CreateControllerChannelConfig("localhost:12345", "published-certificate", Config_);
    ASSERT_TRUE(config->CertificateAuthority);
    EXPECT_EQ(config->CertificateAuthority->Value, "published-certificate");
    EXPECT_FALSE(config->PeerAlternativeHostName);
    EXPECT_EQ(config->EncryptionMode, Config_->EncryptionMode);
    EXPECT_EQ(config->VerificationMode, Config_->VerificationMode);
}

TEST_F(TControllerChannelCacheTest, PreservesTrustAndIgnoresCertificateWhenEncryptionDisabled)
{
    ConfigureTrust();
    Config_->EncryptionMode = NBus::EEncryptionMode::Disabled;
    auto config = CreateControllerChannelConfig("localhost:12345", "published-certificate", Config_);
    ASSERT_TRUE(config->CertificateAuthority);
    EXPECT_EQ(config->CertificateAuthority->Value, Config_->CertificateAuthority->Value);
    EXPECT_EQ(config->PeerAlternativeHostName, Config_->PeerAlternativeHostName);
    EXPECT_EQ(config->EncryptionMode, Config_->EncryptionMode);
    EXPECT_EQ(config->VerificationMode, Config_->VerificationMode);
    EXPECT_EQ(GetChannel("first-certificate"), GetChannel("second-certificate"));
}

TEST_F(TControllerChannelCacheTest, RemovesVerificationStoresOnlyWhenPinning)
{
    ConfigureTrust();
    auto config = CreateControllerChannelConfig("localhost:12345", "published-certificate", Config_);
    ASSERT_EQ(config->SslConfigurationCommands.size(), 1u);
    EXPECT_EQ(config->SslConfigurationCommands[0]->Name, "MinProtocol");
    EXPECT_EQ(config->SslConfigurationCommands[0]->Value, "TLSv1.2");
    ASSERT_EQ(Config_->SslConfigurationCommands.size(), 4u);

    auto fallback = CreateControllerChannelConfig("localhost:12345", std::nullopt, Config_);
    Config_->EncryptionMode = NBus::EEncryptionMode::Disabled;
    auto unencrypted = CreateControllerChannelConfig("localhost:12345", "published-certificate", Config_);
    for (const auto& preserved : {fallback, unencrypted}) {
        ASSERT_EQ(preserved->SslConfigurationCommands.size(), Config_->SslConfigurationCommands.size());
        for (int index = 0; index < std::ssize(Config_->SslConfigurationCommands); ++index) {
            EXPECT_EQ(preserved->SslConfigurationCommands[index]->Name, Config_->SslConfigurationCommands[index]->Name);
            EXPECT_EQ(preserved->SslConfigurationCommands[index]->Value, Config_->SslConfigurationCommands[index]->Value);
        }
    }
}

TEST_F(TControllerChannelCacheTest, PreservesTransportSettingsWhenPinning)
{
    ConfigureTrust();
    Config_->ConnectTimeout = TDuration::Seconds(17);
    Config_->ReadStallTimeout = TDuration::Seconds(23);
    Config_->WriteStallTimeout = TDuration::Seconds(29);
    auto config = CreateControllerChannelConfig("localhost:12345", "published-certificate", Config_);
    EXPECT_EQ(config->ConnectTimeout, Config_->ConnectTimeout);
    EXPECT_EQ(config->ReadStallTimeout, Config_->ReadStallTimeout);
    EXPECT_EQ(config->WriteStallTimeout, Config_->WriteStallTimeout);
}

TEST_F(TControllerChannelCacheTest, ReplacesChannelAfterEffectiveConfigurationChange)
{
    ConfigureTrust();
    auto original = GetChannel();
    Config_->CertificateAuthority->Value = "new-configured-ca";
    auto changedCa = GetChannel();
    EXPECT_NE(original, changedCa);

    Config_->PeerAlternativeHostName = "new-proxy.example.org";
    auto changedHostname = GetChannel();
    EXPECT_NE(changedCa, changedHostname);

    Config_->EncryptionMode = NBus::EEncryptionMode::Disabled;
    auto changedEncryption = GetChannel();
    EXPECT_NE(changedHostname, changedEncryption);

    Config_->VerificationMode = NBus::EVerificationMode::None;
    EXPECT_NE(changedEncryption, GetChannel());
}

TEST_F(TControllerChannelCacheTest, ReplacesTerminatedChannel)
{
    auto channel = GetChannel();
    channel->Terminate(TError("Terminated by test"));
    auto replacement = GetChannel();
    EXPECT_NE(channel, replacement);
    EXPECT_EQ(replacement, GetChannel());
    channel->Terminate(TError("Terminated again by test"));
    EXPECT_EQ(replacement, GetChannel());
}

TEST_F(TControllerChannelCacheTest, SharesConcurrentMisses)
{
    constexpr int ThreadCount = 8;
    std::array<NRpc::IChannelPtr, ThreadCount> channels;
    std::barrier start(ThreadCount);
    std::vector<std::thread> threads;
    for (int index = 0; index < ThreadCount; ++index) {
        threads.push_back(std::thread([&, index] {
            start.arrive_and_wait();
            channels[index] = GetChannel("certificate");
        }));
    }

    for (auto& thread : threads) {
        thread.join();
    }

    for (const auto& channel : channels) {
        EXPECT_EQ(channels[0], channel);
    }
}

TEST_F(TControllerChannelCacheTest, AppliesChangedIdleTtl)
{
    auto channel = GetChannel();
    GetChannel(std::nullopt, TDuration::MilliSeconds(1));
    Sleep(TDuration::MilliSeconds(10));
    EXPECT_NE(channel, GetChannel(std::nullopt, TDuration::MilliSeconds(1)));
}

TEST_F(TControllerChannelCacheTest, RefreshesIdleTimeOnReuse)
{
    auto ttl = TDuration::Seconds(1);
    auto channel = GetChannel(std::nullopt, ttl);
    for (int index = 0; index < 5; ++index) {
        Sleep(TDuration::MilliSeconds(250));
        ASSERT_EQ(channel, GetChannel(std::nullopt, ttl));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
