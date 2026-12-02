#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/core/test_framework/test_key.h>

#include <yt/yt/core/bus/bus.h>
#include <yt/yt/core/bus/client.h>
#include <yt/yt/core/bus/message_handler.h>
#include <yt/yt/core/bus/server.h>

#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/client.h>
#include <yt/yt/core/bus/tcp/dispatcher.h>
#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/bus/unittests/lib/handlers.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/poller.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/blob_output.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/net/connection.h>
#include <yt/yt/core/net/dialer.h>
#include <yt/yt/core/net/listener.h>

#include <yt/yt_proto/yt/core/bus/proto/bus.pb.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/testing/common/network.h>

#include <cstring>
#include <tuple>

namespace NYT::NBus::NTcp::NTests {
namespace {

using namespace NCrypto;
using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

const NLogging::TLogger Logger("SslTest");

void WritePacket(
    TBlobOutput& output,
    EPacketType type,
    TPacketId packetId,
    TSharedRefArray message = {},
    EPacketFlags flags = EPacketFlags::None)
{
    auto encoder = GetYTPacketTranscoderFactory()->CreateEncoder(Logger);
    YT_VERIFY(encoder->Start(type, flags, true, message.Size(), packetId, message));
    while (!encoder->IsFinished()) {
        auto fragment = encoder->GetFragment();
        output.Write(fragment.Begin(), fragment.Size());
        encoder->NextFragment();
    }
}

std::unique_ptr<IPacketDecoder> ReadPacket(const NNet::IConnectionPtr& connection)
{
    auto decoder = GetYTPacketTranscoderFactory()->CreateDecoder(Logger, true);
    while (!decoder->IsFinished()) {
        auto fragment = decoder->GetFragment();
        auto buffer = TSharedMutableRef::Allocate(fragment.Size());
        auto bytesRead = WaitFor(connection->Read(buffer)).ValueOrThrow();
        THROW_ERROR_EXCEPTION_IF(bytesRead == 0, "Connection closed while reading a bus packet");
        std::memcpy(fragment.Begin(), buffer.Begin(), bytesRead);
        THROW_ERROR_EXCEPTION_UNLESS(decoder->Advance(bytesRead), "Failed to decode a bus packet");
    }
    return decoder;
}

TSharedRefArray CreateTlsHandshakeMessage()
{
    NProto::THandshake handshake;
    ToProto(handshake.mutable_connection_id(), TConnectionId::Create());
    handshake.set_encryption_mode(ToProto(EEncryptionMode::Required));
    handshake.set_verification_mode(ToProto(EVerificationMode::Full));

    auto size = sizeof(HandshakeMessageSignature) + handshake.ByteSizeLong();
    TSharedRefArrayBuilder builder(1, size);
    auto part = builder.AllocateAndAdd(size);
    std::memcpy(part.Begin(), &HandshakeMessageSignature, sizeof(HandshakeMessageSignature));
    SerializeProtoToRef(handshake, part.Slice(sizeof(HandshakeMessageSignature), size));
    return builder.Finish();
}

////////////////////////////////////////////////////////////////////////////////

TSharedRefArray CreateMessage(int numParts, int partSize = 1)
{
    auto data = TSharedMutableRef::Allocate(numParts * partSize);

    std::vector<TSharedRef> parts;
    for (int i = 0; i < numParts; ++i) {
        parts.push_back(data.Slice(i * partSize, (i + 1) * partSize));
    }

    return TSharedRefArray(std::move(parts), TSharedRefArray::TMoveParts{});
}

////////////////////////////////////////////////////////////////////////////////

class TEmptyBusHandler
    : public IMessageHandler
{
public:
    void HandleMessage(
        TSharedRefArray /*message*/,
        IBusPtr /*replyBus*/,
        IDirectPlacementTransferPtr /*transfer*/,
        TPacketId /*packetId*/) noexcept override
    { }
};

////////////////////////////////////////////////////////////////////////////////

class TSslTest
    : public testing::Test
{
public:
    NTesting::TPortHolder Port;
    std::string AddressWithHostName;
    std::string AddressWithIpV4;
    std::string AddressWithIpV6;

    TPemBlobConfigPtr CACert;
    TPemBlobConfigPtr PrivateKey;
    TPemBlobConfigPtr CertificateChain;
    TPemBlobConfigPtr CACertWithIPInSAN;
    TPemBlobConfigPtr PrivateKeyWithIpInSAN;
    TPemBlobConfigPtr CertificateChainWithIpInSAN;
    TPemBlobConfigPtr CACertEC;
    TPemBlobConfigPtr PrivateKeyEC;
    TPemBlobConfigPtr CertificateChainEC;

    TSslTest()
    {
        Port = NTesting::GetFreePort();
        AddressWithHostName = Format("localhost:%v", Port);
        AddressWithIpV4 = Format("127.0.0.1:%v", Port);
        AddressWithIpV6 = Format("[::1]:%v", Port);

        CACert = CreateTestKeyFile("ca.pem");
        PrivateKey = CreateTestKeyFile("key.pem");
        CertificateChain = CreateTestKeyFile("cert.pem");
        CACertWithIPInSAN = CreateTestKeyFile("ca_with_ip_in_san.pem");
        PrivateKeyWithIpInSAN = CreateTestKeyFile("key_with_ip_in_san.pem");
        CertificateChainWithIpInSAN = CreateTestKeyFile("cert_with_ip_in_san.pem");

        CACertEC = CreateTestKeyFile("ca_ec.pem");
        PrivateKeyEC = CreateTestKeyFile("key_ec.pem");
        CertificateChainEC = CreateTestKeyFile("cert_ec.pem");
    }
};

////////////////////////////////////////////////////////////////////////////////

class TSslEarlyMessageTest
    : public TSslTest
    , public testing::WithParamInterface<std::tuple<EEncryptionMode, bool>>
{ };

TEST_P(TSslEarlyMessageTest, RejectsPlaintextMessageBeforeTlsHandshake)
{
    auto [encryptionMode, sendSslAck] = GetParam();
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = encryptionMode;
    serverConfig->VerificationMode = EVerificationMode::Ca;
    serverConfig->CertificateAuthority = CACert;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    serverConfig->EnableLocalBypass = false;
    auto handler = New<NBus::NTests::TCountingBusHandler>();
    auto server = CreateBusServer(serverConfig);
    server->Start(handler);

    auto dialer = NNet::CreateDialer(
        New<NNet::TDialerConfig>(),
        TDispatcher::Get()->GetXferPoller(),
        Logger);
    auto connection = WaitFor(dialer->Dial(NNet::TNetworkAddress::CreateIPv6Loopback(Port)))
        .ValueOrThrow();

    // Coalesce the bus handshake and application message in a single write to
    // exercise packets that may already be buffered when TLS is negotiated.
    TBlobOutput output;
    WritePacket(output, EPacketType::Message, TPacketId(1, 0, 0, 0), CreateTlsHandshakeMessage());
    if (sendSslAck) {
        WritePacket(output, EPacketType::SslAck, TPacketId(2, 0, 0, 0));
    }
    WritePacket(output, EPacketType::Message, TPacketId::Create(), CreateMessage(1));
    WaitFor(connection->Write(output.Flush()))
        .ThrowOnError();

    // Wait for rejection before checking the handler's side effect. A missing
    // plaintext response alone would not show whether the message was executed.
    connection->SetReadDeadline(TInstant::Now() + TDuration::Seconds(10));
    auto buffer = TSharedMutableRef::Allocate(1_KB);
    while (true) {
        auto result = WaitFor(connection->Read(buffer));
        if (!result.IsOK()) {
            EXPECT_FALSE(result.FindMatching(NYT::EErrorCode::Timeout)) << ToString(result);
            break;
        }
        if (result.Value() == 0) {
            break;
        }
    }
    EXPECT_EQ(0, handler->GetCount());

    // The same listener must still dispatch a request after mutual TLS succeeds.
    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->VerificationMode = EVerificationMode::Full;
    clientConfig->CertificateAuthority = CACert;
    clientConfig->CertificateChain = CertificateChain;
    clientConfig->PrivateKey = PrivateKey;
    clientConfig->EnableLocalBypass = false;
    auto client = CreateBusClient(clientConfig);
    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    WaitFor(bus->GetReadyFuture().WithTimeout(TDuration::Seconds(10)))
        .ThrowOnError();
    EXPECT_TRUE(bus->IsEncrypted());
    WaitFor(bus->Send(CreateMessage(1), {.TrackingLevel = EDeliveryTrackingLevel::Full})
        .WithTimeout(TDuration::Seconds(10)))
        .ThrowOnError();
    EXPECT_EQ(1, handler->GetCount());

    WaitFor(server->Stop())
        .ThrowOnError();
}

INSTANTIATE_TEST_SUITE_P(
    TSslTest,
    TSslEarlyMessageTest,
    testing::Combine(
        testing::Values(EEncryptionMode::Required, EEncryptionMode::Optional),
        testing::Bool()));

////////////////////////////////////////////////////////////////////////////////

TEST_F(TSslTest, UnencryptedMessageWithoutHandshake)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Optional;
    serverConfig->EnableLocalBypass = false;
    auto handler = New<NBus::NTests::TCountingBusHandler>();
    auto server = CreateBusServer(serverConfig);
    server->Start(handler);

    auto dialer = NNet::CreateDialer(
        New<NNet::TDialerConfig>(),
        TDispatcher::Get()->GetXferPoller(),
        Logger);
    auto connection = WaitFor(dialer->Dial(NNet::TNetworkAddress::CreateIPv6Loopback(Port)))
        .ValueOrThrow();
    connection->SetReadDeadline(TInstant::Now() + TDuration::Seconds(10));

    auto packetId = TPacketId::Create();
    TBlobOutput output;
    WritePacket(output, EPacketType::Message, packetId, CreateMessage(1), EPacketFlags::RequestAcknowledgement);
    WaitFor(connection->Write(output.Flush()))
        .ThrowOnError();

    auto decoder = GetYTPacketTranscoderFactory()->CreateDecoder(Logger, true);
    while (!decoder->IsFinished()) {
        auto fragment = decoder->GetFragment();
        auto buffer = TSharedMutableRef::Allocate(fragment.Size());
        auto bytesRead = WaitFor(connection->Read(buffer)).ValueOrThrow();
        ASSERT_GT(bytesRead, 0u);
        std::memcpy(fragment.Begin(), buffer.Begin(), bytesRead);
        ASSERT_TRUE(decoder->Advance(bytesRead));
    }
    EXPECT_EQ(EPacketType::Ack, decoder->GetPacketType());
    EXPECT_EQ(packetId, decoder->GetPacketId());
    EXPECT_EQ(1, handler->GetCount());

    WaitFor(server->Stop())
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TSslTest, PipelinedHandshakeAndSslAck)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->VerificationMode = EVerificationMode::Ca;
    serverConfig->CertificateAuthority = CACert;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    serverConfig->EnableLocalBypass = false;
    auto handler = New<NBus::NTests::TCountingBusHandler>();
    auto server = CreateBusServer(serverConfig);
    server->Start(handler);

    auto dialer = NNet::CreateDialer(
        New<NNet::TDialerConfig>(),
        TDispatcher::Get()->GetXferPoller(),
        Logger);
    auto connection = WaitFor(dialer->Dial(NNet::TNetworkAddress::CreateIPv6Loopback(Port)))
        .ValueOrThrow();
    connection->SetReadDeadline(TInstant::Now() + TDuration::Seconds(10));

    TBlobOutput output;
    WritePacket(output, EPacketType::Message, TPacketId(1, 0, 0, 0), CreateTlsHandshakeMessage());
    WritePacket(output, EPacketType::SslAck, TPacketId(2, 0, 0, 0));
    WaitFor(connection->Write(output.Flush()))
        .ThrowOnError();

    // Both replies must arrive in order even when the SSL ACK is received
    // before the server has sent its bus handshake.
    for (auto expectedType : {EPacketType::Message, EPacketType::SslAck}) {
        auto decoder = GetYTPacketTranscoderFactory()->CreateDecoder(Logger, true);
        while (!decoder->IsFinished()) {
            auto fragment = decoder->GetFragment();
            auto buffer = TSharedMutableRef::Allocate(fragment.Size());
            auto bytesRead = WaitFor(connection->Read(buffer)).ValueOrThrow();
            ASSERT_GT(bytesRead, 0u);
            std::memcpy(fragment.Begin(), buffer.Begin(), bytesRead);
            ASSERT_TRUE(decoder->Advance(bytesRead));
        }
        EXPECT_EQ(expectedType, decoder->GetPacketType());
        EXPECT_EQ(TPacketId(expectedType == EPacketType::Message ? 1 : 2, 0, 0, 0), decoder->GetPacketId());
    }
    EXPECT_EQ(0, handler->GetCount());

    WaitFor(connection->Abort())
        .ThrowOnError();
    WaitFor(server->Stop())
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

class TSslHandshakeStallTest
    : public TSslTest
    , public testing::WithParamInterface<bool>
{ };

TEST_P(TSslHandshakeStallTest, ClientTlsHandshakeStall)
{
    auto queueMessage = GetParam();
    auto poller = TDispatcher::Get()->GetXferPoller();
    auto listener = NNet::CreateListener(NNet::TNetworkAddress::CreateIPv6Loopback(Port), poller, poller);
    auto acceptFuture = listener->Accept();

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithIpV6);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->CertificateChain = CertificateChain;
    clientConfig->PrivateKey = PrivateKey;
    clientConfig->EnableLocalBypass = false;
    clientConfig->ReadStallTimeout = TDuration::MilliSeconds(500);
    auto client = CreateBusClient(clientConfig);
    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    TFuture<void> sendFuture;
    if (queueMessage) {
        sendFuture = bus->Send(CreateMessage(1), {.TrackingLevel = EDeliveryTrackingLevel::Full});
    }

    auto connection = WaitFor(acceptFuture.WithTimeout(TDuration::Seconds(15))).ValueOrThrow();
    listener->Shutdown();
    connection->SetReadDeadline(TInstant::Now() + TDuration::Seconds(15));
    EXPECT_EQ(EPacketType::Message, ReadPacket(connection)->GetPacketType());

    TBlobOutput output;
    WritePacket(output, EPacketType::Message, TPacketId(1, 0, 0, 0), CreateTlsHandshakeMessage());
    WaitFor(connection->Write(output.Flush())).ThrowOnError();
    EXPECT_EQ(EPacketType::SslAck, ReadPacket(connection)->GetPacketType());
    WritePacket(output, EPacketType::SslAck, TPacketId(2, 0, 0, 0));
    WaitFor(connection->Write(output.Flush())).ThrowOnError();

    // Receive ClientHello, then leave the TLS handshake pending without replying.
    auto buffer = TSharedMutableRef::Allocate(1_KB);
    EXPECT_GT(WaitFor(connection->Read(buffer)).ValueOrThrow(), 0u);
    connection->SetReadDeadline(std::nullopt);
    auto error = WaitFor(bus->GetReadyFuture().WithTimeout(TDuration::Seconds(15)));
    EXPECT_EQ(EErrorCode::TransportError, error.GetCode());
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(error.ThrowOnError(), TErrorException, "Socket read stalled");

    WaitFor(connection->Abort()).ThrowOnError();
    if (queueMessage) {
        auto sendError = WaitFor(sendFuture.WithTimeout(TDuration::Seconds(15)));
        EXPECT_EQ(EErrorCode::TransportError, sendError.GetCode());
        EXPECT_THROW_MESSAGE_HAS_SUBSTR(sendError.ThrowOnError(), TErrorException, "Socket read stalled");
    }
}

INSTANTIATE_TEST_SUITE_P(
    TSslTest,
    TSslHandshakeStallTest,
    testing::Bool());

TEST_F(TSslTest, ServerTlsHandshakeStallWithoutMessages)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    serverConfig->EnableLocalBypass = false;
    serverConfig->ReadStallTimeout = TDuration::Seconds(1);
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto dialer = NNet::CreateDialer(New<NNet::TDialerConfig>(), TDispatcher::Get()->GetXferPoller(), Logger);
    auto connection = WaitFor(dialer->Dial(NNet::TNetworkAddress::CreateIPv6Loopback(Port))).ValueOrThrow();
    connection->SetReadDeadline(TInstant::Now() + TDuration::Seconds(20));
    TBlobOutput output;
    WritePacket(output, EPacketType::Message, TPacketId(1, 0, 0, 0), CreateTlsHandshakeMessage());
    WritePacket(output, EPacketType::SslAck, TPacketId(2, 0, 0, 0));
    WaitFor(connection->Write(output.Flush())).ThrowOnError();
    EXPECT_EQ(EPacketType::Message, ReadPacket(connection)->GetPacketType());
    EXPECT_EQ(EPacketType::SslAck, ReadPacket(connection)->GetPacketType());

    // A partial ClientHello keeps making progress for longer than the timeout.
    // Once it stops arriving, the unauthenticated connection must be closed.
    auto buffer = TSharedMutableRef::Allocate(1);
    auto closedFuture = connection->Read(buffer);
    constexpr char PartialClientHello[] = {0x16, 0x03, 0x03, 0x00, 0x40, 0x01, 0x00, 0x00, 0x3c};
    for (auto byte : PartialClientHello) {
        WaitFor(connection->Write(TSharedRef::FromString(std::string(1, byte)))).ThrowOnError();
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(250));
        EXPECT_FALSE(closedFuture.IsSet());
    }
    auto result = WaitFor(closedFuture);
    if (result.IsOK()) {
        EXPECT_EQ(0u, result.Value());
    } else {
        EXPECT_FALSE(result.FindMatching(NYT::EErrorCode::Timeout)) << ToString(result);
    }

    WaitFor(connection->Abort()).ThrowOnError();
    WaitFor(server->Stop()).ThrowOnError();
}

TEST_F(TSslTest, CompletedTlsHandshakeDisarmsStallDetection)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    serverConfig->EnableLocalBypass = false;
    serverConfig->ReadStallTimeout = TDuration::Seconds(1);
    serverConfig->WriteStallTimeout = TDuration::Seconds(1);
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->EnableLocalBypass = false;
    clientConfig->ReadStallTimeout = TDuration::Seconds(1);
    clientConfig->WriteStallTimeout = TDuration::Seconds(1);
    auto client = CreateBusClient(clientConfig);
    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    WaitFor(bus->GetReadyFuture().WithTimeout(TDuration::Seconds(5))).ThrowOnError();
    WaitFor(bus->Send(CreateMessage(1), {.TrackingLevel = EDeliveryTrackingLevel::Full})
        .WithTimeout(TDuration::Seconds(5))).ThrowOnError();

    TDelayedExecutor::WaitForDuration(TDuration::Seconds(2));
    WaitFor(bus->Send(CreateMessage(1), {.TrackingLevel = EDeliveryTrackingLevel::Full})
        .WithTimeout(TDuration::Seconds(5))).ThrowOnError();
    WaitFor(server->Stop()).ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TSslTest, RequiredAndRequiredEncryptionMode)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_TRUE(bus->IsEncrypted());

    auto message = CreateMessage(1);
    auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
    EXPECT_TRUE(WaitFor(sendFuture).IsOK());

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, RequiredAndOptionalEncryptionMode)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Optional;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_TRUE(bus->IsEncrypted());

    auto message = CreateMessage(1);
    auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
    EXPECT_TRUE(WaitFor(sendFuture).IsOK());

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, OptionalAndRequiredEncryptionMode)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Optional;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_TRUE(bus->IsEncrypted());

    auto message = CreateMessage(1);
    auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
    EXPECT_TRUE(WaitFor(sendFuture).IsOK());

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, OptionalAndOptionalEncryptionMode)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Optional;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Optional;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_FALSE(bus->IsEncrypted());

    auto message = CreateMessage(1);
    auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
    EXPECT_TRUE(WaitFor(sendFuture).IsOK());

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, DisabledAndDisabledEncryptionMode)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Disabled;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Disabled;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_FALSE(bus->IsEncrypted());

    auto message = CreateMessage(1);
    auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
    EXPECT_TRUE(WaitFor(sendFuture).IsOK());

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, RequiredAndDisabledEncryptionMode)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Disabled;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    auto error = WaitFor(bus->GetReadyFuture());
    EXPECT_FALSE(error.IsOK());
    EXPECT_EQ(error.GetCode(), EErrorCode::SslError);

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, DisabledAndRequiredEncryptionMode)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Disabled;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    auto error = WaitFor(bus->GetReadyFuture());
    EXPECT_FALSE(error.IsOK());
    EXPECT_EQ(error.GetCode(), EErrorCode::SslError);

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, DisabledAndOptionalEncryptionMode)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Disabled;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Optional;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_FALSE(bus->IsEncrypted());

    auto message = CreateMessage(1);
    auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
    EXPECT_TRUE(WaitFor(sendFuture).IsOK());

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, OptionalAndDisabledEncryptionMode)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Optional;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Disabled;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_FALSE(bus->IsEncrypted());

    auto message = CreateMessage(1);
    auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
    EXPECT_TRUE(WaitFor(sendFuture).IsOK());

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, CAVerificationModeFailure)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->VerificationMode = EVerificationMode::None;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->VerificationMode = EVerificationMode::Ca;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    auto error = WaitFor(bus->GetReadyFuture());
    EXPECT_FALSE(error.IsOK());
    EXPECT_EQ(error.GetCode(), EErrorCode::SslError);

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, CAVerificationModeSuccess)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->VerificationMode = EVerificationMode::None;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->CertificateAuthority = CACert;
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->VerificationMode = EVerificationMode::Ca;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_TRUE(bus->IsEncrypted());

    for (int i = 0; i < 2; ++i) {
        auto message = CreateMessage(1);
        auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
        Cerr << WaitFor(sendFuture).GetMessage() << Endl;
        EXPECT_TRUE(WaitFor(sendFuture).IsOK());
    }

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, FullVerificationModeByHostName)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->VerificationMode = EVerificationMode::None;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->VerificationMode = EVerificationMode::Full;
    clientConfig->CertificateAuthority = CACert;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    // This test should pass since key pair is issued for CN=localhost.
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_TRUE(bus->IsEncrypted());

    auto message = CreateMessage(1);
    auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
    EXPECT_TRUE(WaitFor(sendFuture).IsOK());

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, FullVerificationModeByIpAddress)
{
    // Connect via ipv4 and ipv6 addresses.
    for (const auto& address : {AddressWithIpV4, AddressWithIpV6}) {
        auto serverConfig = TBusServerConfig::CreateTcp(Port);
        serverConfig->EncryptionMode = EEncryptionMode::Required;
        serverConfig->VerificationMode = EVerificationMode::None;
        serverConfig->CertificateChain = CertificateChainWithIpInSAN;
        serverConfig->PrivateKey = PrivateKeyWithIpInSAN;
        auto server = CreateBusServer(serverConfig);
        server->Start(New<TEmptyBusHandler>());

        auto clientConfig = TBusClientConfig::CreateTcp(address);
        clientConfig->EncryptionMode = EEncryptionMode::Required;
        clientConfig->VerificationMode = EVerificationMode::Full;
        clientConfig->CertificateAuthority = CACertWithIPInSAN;
        auto client = CreateBusClient(clientConfig);

        auto bus = client->CreateBus(New<TEmptyBusHandler>());
        // This test should pass since (127.0.0.1 | [::1]) is in SAN.
        EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
        EXPECT_TRUE(bus->IsEncrypted());

        auto message = CreateMessage(1);
        auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
        EXPECT_TRUE(WaitFor(sendFuture).IsOK());

        WaitFor(server->Stop())
            .ThrowOnError();
    }
}

TEST_F(TSslTest, FullVerificationByAlternativeHostName)
{
    for (const auto& address : {AddressWithIpV4, AddressWithIpV6}) {
        auto serverConfig = TBusServerConfig::CreateTcp(Port);
        serverConfig->EncryptionMode = EEncryptionMode::Required;
        serverConfig->VerificationMode = EVerificationMode::None;
        serverConfig->CertificateChain = CertificateChain;
        serverConfig->PrivateKey = PrivateKey;
        auto server = CreateBusServer(serverConfig);
        server->Start(New<TEmptyBusHandler>());

        // Connect via IP.
        auto clientConfig = TBusClientConfig::CreateTcp(address);
        clientConfig->EncryptionMode = EEncryptionMode::Required;
        clientConfig->VerificationMode = EVerificationMode::Full;
        clientConfig->CertificateAuthority = CACert;

        {
            auto client = CreateBusClient(clientConfig);
            auto bus = client->CreateBus(New<TEmptyBusHandler>());
            // This test should fail since (127.0.0.1 | [::1]) != localhost.
            EXPECT_THROW_MESSAGE_HAS_SUBSTR(
                WaitFor(bus->GetReadyFuture()).ThrowOnError(),
                NYT::TErrorException,
                "Failed to establish TLS/SSL session");
        }

        // Connect via IP with Alt Hostname.
        clientConfig->PeerAlternativeHostName = "localhost";
        auto client = CreateBusClient(clientConfig);

        auto bus = client->CreateBus(New<TEmptyBusHandler>());
        // This test should pass since key pair is issued for CN=localhost.
        EXPECT_NO_THROW(WaitFor(bus->GetReadyFuture()).ThrowOnError());
        EXPECT_TRUE(bus->IsEncrypted());

        auto message = CreateMessage(1);
        auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
        EXPECT_NO_THROW(WaitFor(sendFuture).ThrowOnError());

        WaitFor(server->Stop())
            .ThrowOnError();
    }
}

TEST_F(TSslTest, MutualVerificationSuccess)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->VerificationMode = EVerificationMode::Full;
    serverConfig->CertificateAuthority = CACert;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->VerificationMode = EVerificationMode::Full;
    clientConfig->CertificateAuthority = CACert;
    clientConfig->CertificateChain = CertificateChain;
    clientConfig->PrivateKey = PrivateKey;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    WaitFor(bus->GetReadyFuture()).ThrowOnError();
    EXPECT_TRUE(bus->IsEncrypted());

    auto message = CreateMessage(1);
    auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
    WaitFor(sendFuture).ThrowOnError();

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, MutualVerificationFailedWithoutClientCertificate)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->VerificationMode = EVerificationMode::Full;
    serverConfig->CertificateAuthority = CACert;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->VerificationMode = EVerificationMode::Full;
    clientConfig->CertificateAuthority = CACert;
    // Not sending client certificate.
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    auto error = WaitFor(bus->GetReadyFuture());

    if (!error.IsOK()) {
        // Client should get error after BUS handshake and avoid TLS handshake.
        EXPECT_EQ(error.GetCode(), EErrorCode::SslError);
        EXPECT_THROW_MESSAGE_HAS_SUBSTR(
            error.ThrowOnError(),
            NYT::TErrorException,
            "Server requested TLS/SSL client certificate for connection");
    } else {
        // Check that connection is terminated by server after TLS handshake.
        EXPECT_TRUE(bus->IsEncrypted());

        auto message = CreateMessage(1);
        auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
        auto error = WaitFor(sendFuture);
        EXPECT_EQ(error.GetCode(), EErrorCode::SslError);
        EXPECT_THROW_MESSAGE_HAS_SUBSTR(
            error.ThrowOnError(),
            NYT::TErrorException,
            "alert certificate required");

        THROW_ERROR_EXCEPTION("Mutual TLS failed only after TLS handshake");
    }

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, MutualVerificationFailedWithWrongClientCertificate)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->VerificationMode = EVerificationMode::Full;
    serverConfig->CertificateAuthority = CACert;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    serverConfig->EnableLocalBypass = false;
    auto handler = New<NBus::NTests::TCountingBusHandler>();
    auto server = CreateBusServer(serverConfig);
    server->Start(handler);

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->VerificationMode = EVerificationMode::Full;
    clientConfig->CertificateAuthority = CACert;
    // Send client certificate signed by different authority.
    clientConfig->CertificateChain = CertificateChainWithIpInSAN;
    clientConfig->PrivateKey = PrivateKeyWithIpInSAN;
    clientConfig->EnableLocalBypass = false;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    auto sendFuture = bus->Send(CreateMessage(1), {.TrackingLevel = EDeliveryTrackingLevel::Full});
    auto error = WaitFor(bus->GetReadyFuture());
    if (!error.IsOK()) {
        // Connection could be terminated on TLS handshake.
        EXPECT_EQ(error.GetCode(), EErrorCode::SslError);
        EXPECT_THROW_MESSAGE_HAS_SUBSTR(
            error.ThrowOnError(),
            NYT::TErrorException,
            "alert unknown ca");
    } else {
        // For TLS1.3 connection is terminated after TLS handshake.
        EXPECT_TRUE(bus->IsEncrypted());

        auto error = WaitFor(sendFuture);
        if (ToString(error).Contains("Connection reset by peer")) {
            // This can happen if SSL_shutdown failed with EWOULDBLOCK.
            EXPECT_EQ(error.GetCode(), EErrorCode::TransportError);
        } else {
            EXPECT_EQ(error.GetCode(), EErrorCode::SslError);
            EXPECT_THROW_MESSAGE_HAS_SUBSTR(
                error.ThrowOnError(),
                NYT::TErrorException,
                "alert unknown ca");
        }
    }

    EXPECT_FALSE(WaitFor(sendFuture).IsOK());
    EXPECT_EQ(0, handler->GetCount());

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, ServerCipherList)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->VerificationMode = EVerificationMode::None;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    serverConfig->CipherList = "AES128-GCM-SHA256:PSK-AES128-GCM-SHA256";
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->VerificationMode = EVerificationMode::None;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_TRUE(bus->IsEncrypted());

    for (int i = 0; i < 2; ++i) {
        auto message = CreateMessage(1);
        auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
        Cerr << WaitFor(sendFuture).GetMessage() << Endl;
        EXPECT_TRUE(WaitFor(sendFuture).IsOK());
    }

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, DifferentCipherLists)
{
    auto cipherStringAES128 = TSslContextCommand::Create("CipherString", "AES128-GCM-SHA256");
    auto cipherSuitesAES128 = TSslContextCommand::Create("CipherSuites", "TLS_AES_128_GCM_SHA256");
    auto cipherStringAES256 = TSslContextCommand::Create("CipherString", "AES256-GCM-SHA384");
    auto cipherSuitesAES256 = TSslContextCommand::Create("CipherSuites", "TLS_AES_256_GCM_SHA384");
    auto maxProtocolTLS1_2 = TSslContextCommand::Create("MaxProtocol", "TLSv1.2");

    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->VerificationMode = EVerificationMode::None;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    serverConfig->SslConfigurationCommands.push_back(cipherStringAES256);
    serverConfig->SslConfigurationCommands.push_back(cipherSuitesAES256);
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->VerificationMode = EVerificationMode::None;
    clientConfig->SslConfigurationCommands.push_back(cipherStringAES128);
    clientConfig->SslConfigurationCommands.push_back(cipherSuitesAES128);
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    auto error = WaitFor(bus->GetReadyFuture());
    EXPECT_FALSE(error.IsOK());
    EXPECT_EQ(error.GetCode(), EErrorCode::SslError);

    {
        clientConfig->SslConfigurationCommands.push_back(maxProtocolTLS1_2);
        auto client = CreateBusClient(clientConfig);
        auto bus = client->CreateBus(New<TEmptyBusHandler>());
        EXPECT_FALSE(WaitFor(bus->GetReadyFuture()).IsOK());
    }

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, FullVerificationWithEllipticCurve)
{
    // Connect via localhost, ipv4 and ipv6 addresses.
    for (const auto& address : {AddressWithHostName, AddressWithIpV4, AddressWithIpV6}) {
        auto serverConfig = TBusServerConfig::CreateTcp(Port);
        serverConfig->EncryptionMode = EEncryptionMode::Required;
        serverConfig->VerificationMode = EVerificationMode::None;
        serverConfig->CertificateChain = CertificateChainEC;
        serverConfig->PrivateKey = PrivateKeyEC;
        auto server = CreateBusServer(serverConfig);
        server->Start(New<TEmptyBusHandler>());

        auto clientConfig = TBusClientConfig::CreateTcp(address);
        clientConfig->EncryptionMode = EEncryptionMode::Required;
        clientConfig->VerificationMode = EVerificationMode::Full;
        clientConfig->CertificateAuthority = CACertEC;
        auto client = CreateBusClient(clientConfig);

        auto bus = client->CreateBus(New<TEmptyBusHandler>());
        // This test should pass since (localhost | 127.0.0.1 | [::1]) is in SAN.
        EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
        EXPECT_TRUE(bus->IsEncrypted());

        auto message = CreateMessage(1);
        auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
        EXPECT_TRUE(WaitFor(sendFuture).IsOK());

        WaitFor(server->Stop())
            .ThrowOnError();
    }
}

TEST_F(TSslTest, ServerStop)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_TRUE(bus->IsEncrypted());

    WaitFor(server->Stop())
        .ThrowOnError();

    auto message = CreateMessage(1);
    auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
    auto error = WaitFor(sendFuture);
    EXPECT_EQ(error.GetCode(), EErrorCode::TransportError);

    auto errorMessage = ToString(error);
    EXPECT_TRUE(errorMessage.Contains("Connection reset by peer") || errorMessage.Contains("Socket was closed"));
}

TEST_F(TSslTest, BlackHole)
{
    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->ReadStallTimeout = TDuration::Seconds(1);
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    EXPECT_TRUE(WaitFor(bus->GetReadyFuture()).IsOK());
    EXPECT_TRUE(bus->IsEncrypted());

    // Block all traffic from server.
    try {
        bus->SetTosLevel(BlackHoleTosLevel);
    } catch (const TErrorException& ex) {
        WaitFor(server->Stop())
            .ThrowOnError();
        GTEST_SKIP() << "Socket input filtering is unavailable: " << ex.what();
    }

    auto message = CreateMessage(1);
    auto sendFuture = bus->Send(message, {.TrackingLevel = EDeliveryTrackingLevel::Full});
    auto error = WaitFor(sendFuture);
    EXPECT_EQ(error.GetCode(), EErrorCode::TransportError);
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        error.ThrowOnError(),
        NYT::TErrorException,
        "Socket read stalled");

    WaitFor(server->Stop())
        .ThrowOnError();
}

TEST_F(TSslTest, IncorrectConfig)
{
    auto unknownCommand = TSslContextCommand::Create("UnknownCommand", "Argument");

    auto serverConfig = TBusServerConfig::CreateTcp(Port);
    serverConfig->EncryptionMode = EEncryptionMode::Required;
    serverConfig->VerificationMode = EVerificationMode::None;
    serverConfig->CertificateChain = CertificateChain;
    serverConfig->PrivateKey = PrivateKey;
    serverConfig->SslConfigurationCommands.push_back(unknownCommand);
    auto server = CreateBusServer(serverConfig);
    server->Start(New<TEmptyBusHandler>());

    auto clientConfig = TBusClientConfig::CreateTcp(AddressWithHostName);
    clientConfig->EncryptionMode = EEncryptionMode::Required;
    clientConfig->VerificationMode = EVerificationMode::None;
    clientConfig->SslConfigurationCommands.push_back(unknownCommand);
    auto client = CreateBusClient(clientConfig);

    auto bus = client->CreateBus(New<TEmptyBusHandler>());
    auto error = WaitForFast(bus->GetReadyFuture());
    EXPECT_FALSE(error.IsOK());
    EXPECT_EQ(error.GetCode(), EErrorCode::SslError);
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        error.ThrowOnError(),
        NYT::TErrorException,
        "Failed to load TLS/SSL certificates");

    WaitForFast(server->Stop())
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NBus::NTcp::NTests
