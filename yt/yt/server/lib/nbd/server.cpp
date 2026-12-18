#include "server.h"

#include "block_device.h"
#include "profiler.h"
#include "protocol.h"

#include <yt/yt/library/nbd/config.h>

#include <yt/yt/core/net/address.h>
#include <yt/yt/core/net/connection.h>
#include <yt/yt/core/net/listener.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/virtual.h>
#include <yt/yt/core/ytree/ypath_service.h>

#include <library/cpp/yt/misc/guid.h>

#include <library/cpp/yt/system/atomic_object.h>
#include <library/cpp/yt/system/rw_spin_lock.h>

#include <util/system/byteorder.h>

namespace NYT::NNbd {

using namespace NConcurrency;
using namespace NNet;
using namespace NProfiling;
using namespace NThreading;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

using TConnectionId = TGuid;

DEFINE_ENUM(EConnectionState,
    (Handshake)
    (Transmission)
);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TNbdServer)

struct TNbdNetworkBufferTag
{ };

constexpr auto ConnectionAbortDelay = TDuration::Seconds(5);

class TNbdServer
    : public INbdServer
{
public:
    TNbdServer(
        TNbdServerConfigPtr config,
        IPollerPtr poller,
        IInvokerPtr invoker)
        : Config_(std::move(config))
        , Poller_(std::move(poller))
        , Invoker_(std::move(invoker))
    {
        ++NbdServerCount_;
        TNbdProfilerCounters::Get()->GetGauge({}, "/server/count").Update(NbdServerCount_);
        TNbdProfilerCounters::Get()->GetCounter({}, "/server/created").Increment(1);
    }

    ~TNbdServer()
    {
        --NbdServerCount_;
        TNbdProfilerCounters::Get()->GetGauge({}, "/server/count").Update(NbdServerCount_);
        TNbdProfilerCounters::Get()->GetCounter({}, "/server/removed").Increment(1);
    }

    void Start()
    {
        YT_TLOG_INFO("Starting NBD server");

        try {
            int maxBacklogSize = 0;
            TNetworkAddress address;

            if (Config_->UnixDomainSocket) {
                maxBacklogSize = Config_->UnixDomainSocket->MaxBacklogSize;
                address = TNetworkAddress::CreateUnixDomainSocketAddress(Config_->UnixDomainSocket->Path);

                // Delete unix domain socket prior to binding.
                if (unlink(Config_->UnixDomainSocket->Path.c_str()) == -1 && LastSystemError() != ENOENT) {
                    THROW_ERROR_EXCEPTION(
                        "Failed to remove unix domain socket %v",
                        address)
                        .With(TError::FromSystem());
                }
            } else if (Config_->InternetDomainSocket) {
                maxBacklogSize = Config_->InternetDomainSocket->MaxBacklogSize;
                address = TNetworkAddress::CreateIPv6Any(Config_->InternetDomainSocket->Port);
            } else {
                THROW_ERROR_EXCEPTION("NBD server config must contain socket section");
            }

            YT_TLOG_INFO("Creating listener")
                .With("Address", address);

            Listener_ = CreateListener(
                address,
                Poller_,
                Poller_,
                maxBacklogSize);

            YT_TLOG_INFO("Created listener")
                .With("Address", address);

            AcceptConnection();
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Failed to start NBD server")
                .With(ex);
            throw;
        }

        YT_TLOG_INFO("Started NBD server");
    }

    void RegisterDevice(
        const std::string& name,
        IBlockDevicePtr device) override
    {
        YT_TLOG_INFO("Registering device")
            .With("Name", name)
            .With("Description", device->GetDescription());

        auto guard = WriterGuard(NameToDeviceLock_);
        auto [it, inserted] = NameToDevice_.emplace(name, device);
        if (!inserted) {
            auto error = TError("Device %Qv with %Qv is already registered",
                name,
                device->GetDescription());

            YT_TLOG_WARNING("Device is already registered")
                .With(error);
            THROW_ERROR_EXCEPTION(error);
        }

        TNbdProfilerCounters::Get()->GetCounter(TNbdProfilerCounters::MakeTagSet(device->GetProfileSensorTag()), "/device/registered").Increment(1);

        YT_TLOG_INFO("Registered device")
            .With("Name", name)
            .With("Description", device->GetDescription());
    }

    IBlockDevicePtr TryUnregisterDevice(const std::string& name) override
    {
        YT_TLOG_INFO("Unregistering device")
            .With("Name", name);

        auto guard = WriterGuard(NameToDeviceLock_);
        auto it = NameToDevice_.find(name);
        if (it == NameToDevice_.end()) {
            YT_TLOG_INFO("Can not unregister unknown device")
                .With("Name", name);
            return nullptr;
        }

        TNbdProfilerCounters::Get()->GetCounter(TNbdProfilerCounters::MakeTagSet(it->second->GetProfileSensorTag()), "/device/unregistered").Increment(1);

        auto device = it->second;
        NameToDevice_.erase(it);

        YT_TLOG_INFO("Unregistered device")
            .With("Name", name);
        return device;
    }

    bool IsDeviceRegistered(const std::string& name) const override
    {
        auto guard = ReaderGuard(NameToDeviceLock_);
        return NameToDevice_.contains(name);
    }

    IBlockDevicePtr GetDeviceOrThrow(const std::string& name) const override
    {
        auto device = FindDevice(name);
        if (!device) {
            THROW_ERROR_EXCEPTION("No such device %Qv",
                name);
        }
        return device;
    }

    IBlockDevicePtr FindDevice(const std::string& name) const override
    {
        auto guard = ReaderGuard(NameToDeviceLock_);
        return GetOrDefault(NameToDevice_, name);
    }

    const NLogging::TLogger& GetLogger() const override
    {
        return Logger;
    }

    IInvokerPtr GetInvoker() const override
    {
        return Invoker_;
    }

    IYPathServicePtr GetOrchidService() const override
    {
        return OrchidService_;
    }

    const TNbdServerConfigPtr& GetConfig() const
    {
        return Config_;
    }

private:
    static std::atomic<int> NbdServerCount_;

    const TGuid ServerId_ = TGuid::Create();

    const NLogging::TLogger Logger = NbdLogger()
        .WithTag("ServerId", ServerId_);

    const TNbdServerConfigPtr Config_;
    const IPollerPtr Poller_;
    const IInvokerPtr Invoker_;

    const std::string Address_ = Config_->GetAddress();
    const IYPathServicePtr OrchidService_ = CreateOrchidService();

    IListenerPtr Listener_;

    mutable YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, NameToDeviceLock_);
    THashMap<std::string, IBlockDevicePtr> NameToDevice_;

    class TConnectionHandler;
    using TConnectionHandlerPtr = TIntrusivePtr<TConnectionHandler>;

    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, IdToConnectionLock_);
    THashMap<TConnectionId, TWeakPtr<TConnectionHandler>> IdToConnection_;

    std::vector<std::pair<std::string, IBlockDevicePtr>> ListDevices()
    {
        auto guard = ReaderGuard(NameToDeviceLock_);
        return {NameToDevice_.begin(), NameToDevice_.end()};
    }

    class TConnectionHandler
        : public TRefCounted
    {
    public:
        TConnectionHandler(
            TNbdServerPtr server,
            IConnectionPtr connection)
            : Server_(std::move(server))
            , Connection_(std::move(connection))
            , Logger(Server_->GetLogger().WithTag("ConnectionId", ConnectionId_))
            , ResponseInvoker_(CreateBoundedConcurrencyInvoker(Server_->GetInvoker(), /*maxConcurrentInvocations*/ 1))
        { }

        void Run()
        {
            YT_UNUSED_FUTURE(BIND(&TConnectionHandler::FiberMain, MakeStrong(this))
                .AsyncVia(Server_->GetInvoker())
                .Run());
        }

        TConnectionId GetConnectionId() const
        {
            return ConnectionId_;
        }

        IYPathServicePtr GetOrchidService()
        {
            return IYPathService::FromProducer(BIND(&TConnectionHandler::BuildOrchid, MakeWeak(this)));
        }

    private:
        const TNbdServerPtr Server_;
        const IConnectionPtr Connection_;
        const TConnectionId ConnectionId_ = TConnectionId::Create();

        NLogging::TLogger Logger;
        const IInvokerPtr ResponseInvoker_;

        IBlockDevicePtr Device_;
        std::atomic<bool> Abort_ = false;
        TCallback<void(const TError&)> DeviceErrorCallback_;

        struct TStatus
        {
            EConnectionState State = EConnectionState::Handshake;
            //! The export the client selected; unset until #NBD_OPT_EXPORT_NAME.
            std::optional<std::string> ExportName;
        };

        //! Written from the handler fiber, read by the orchid.
        TAtomicObject<TStatus> Status_;

        void BuildOrchid(NYson::IYsonConsumer* consumer) const
        {
            auto status = Status_.Load();
            BuildYsonFluently(consumer)
                .BeginMap()
                    .Item("remote_address").Value(ToString(Connection_->GetRemoteAddress()))
                    .DoIf(status.ExportName.has_value(), [&] (TFluentMap fluent) {
                        fluent.Item("export").Value(*status.ExportName);
                    })
                    .Item("state").Value(status.State)
                .EndMap();
        }

        void FiberMain()
        {
            auto unregisterGuard = Finally([&] {
                if (Device_) {
                    Device_->UnsubscribeError(DeviceErrorCallback_);
                }
                Server_->UnregisterConnection(ConnectionId_);
            });

            YT_TLOG_INFO("Connection accepted")
                .With("RemoteAddress", Connection_->GetRemoteAddress());

            try {
                try {
                    DoHandshake();
                    TNbdProfilerCounters::Get()->GetCounter(NProfiling::TTagSet({{"status", "success"}}), "/server/connection/handshaked").Increment(1);
                } catch (const std::exception& ex) {
                    TNbdProfilerCounters::Get()->GetCounter(NProfiling::TTagSet({{"status", "failure"}}), "/server/connection/handshaked").Increment(1);
                    throw;
                }

                if (Abort_) {
                    return;
                }
                DoTransmission();
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Connection failed")
                    .With(ex);
            }
        }

        void DoHandshake()
        {
            YT_TLOG_INFO("Handshake phase entered");

            {
                TServerHandshakeMessage message{
                    .Magic1 = HostToInet(TServerHandshakeMessage::ExpectedHostMagic1),
                    .Magic2 = HostToInet(TServerHandshakeMessage::ExpectedHostMagic2),
                    .Flags = HostToInet(EServerHandshakeFlags::NBD_FLAG_FIXED_NEWSTYLE),
                };
                WritePod(message);
            }

            {
                auto netFlags = ReadPod<EClientHandshakeFlags>();
                auto flags = InetToHost(netFlags);
                YT_TLOG_INFO("Received client flags")
                    .WithFormat("Flags", "%x", flags);
                if (flags != EClientHandshakeFlags::NBD_FLAG_C_FIXED_NEWSTYLE) {
                    THROW_ERROR_EXCEPTION("Unsupported client flags")
                        .With("flags", flags);
                }
            }

            while (!Device_ && !Abort_) {
                auto message = ReadPod<TClientOptionMessage>();

                auto magic = InetToHost(message.Magic);
                if (magic != TClientOptionMessage::ExpectedHostMagic) {
                    THROW_ERROR_EXCEPTION("Invalid client option magic")
                        .With("expected_magic", TClientOptionMessage::ExpectedHostMagic)
                        .With("actual_magic", magic);
                }

                auto length = InetToHost(message.Length);
                if (length > TClientOptionMessage::MaxLength) {
                    THROW_ERROR_EXCEPTION("Client option is too long")
                        .With("max_length", TClientOptionMessage::MaxLength)
                        .With("actual_length", length);
                }

                auto option = InetToHost(message.Option);
                auto payload = ReadBuffer(length);
                HandleClientOption(option, payload);
            }
        }

        void DoTransmission()
        {
            Status_.Transform([] (TStatus& status) {
                status.State = EConnectionState::Transmission;
            });

            YT_TLOG_INFO("Transmission phase entered");

            while (!Abort_) {
                auto message = ReadPod<TClientRequestMessage>();

                auto magic = InetToHost(message.Magic);
                if (magic != TClientRequestMessage::ExpectedHostMagic) {
                    THROW_ERROR_EXCEPTION("Invalid client request magic")
                        .With("expected_magic", TClientRequestMessage::ExpectedHostMagic)
                        .With("actual_magic", magic);
                }

                // The bound guards the buffered read and write payloads; a trim carries none, and the
                // kernel may discard an arbitrarily large range in one request.
                auto length = InetToHost(message.Length);
                if (InetToHost(message.Type) != ECommandType::NBD_CMD_TRIM &&
                    length > TClientRequestMessage::MaxLength)
                {
                    THROW_ERROR_EXCEPTION("Client request is too long")
                        .With("max_length", TClientRequestMessage::MaxLength)
                        .With("actual_length", length);
                }

                HandleClientRequest(message);
            }
        }

        void HandleClientOption(EClientOption option, const TSharedRef& payload)
        {
            switch (option) {
                case EClientOption::NBD_OPT_ABORT:
                    TNbdProfilerCounters::Get()->GetCounter({}, "/server/request/opt_abort").Increment(1);
                    HandleAbortOption(payload);
                    break;

                case EClientOption::NBD_OPT_LIST:
                    TNbdProfilerCounters::Get()->GetCounter({}, "/server/request/opt_list").Increment(1);
                    HandleListOption(payload);
                    break;

                case EClientOption::NBD_OPT_EXPORT_NAME:
                    TNbdProfilerCounters::Get()->GetCounter({}, "/server/request/opt_export_name").Increment(1);
                    HandleExportNameOption(payload);
                    break;

                default:
                    YT_TLOG_INFO("Received unknown client option")
                        .With("Option", option)
                        .With("PayloadLength", payload.size());
                    WriteOptionResponse(option, EServerOptionReply::NBD_REP_ERR_UNSUP);
                    break;
            }
        }

        void HandleAbortOption(const TSharedRef& payload)
        {
            YT_TLOG_INFO("Received NBD_OPT_ABORT client option, closing connection");

            if (!payload.empty()) {
                WriteOptionErrorResponseOnNonemptyPayload(EClientOption::NBD_OPT_ABORT);
                return;
            }

            WriteOptionResponse(EClientOption::NBD_OPT_ABORT, EServerOptionReply::NBD_REP_ACK);

            Abort_ = true;
        }

        void HandleListOption(const TSharedRef& payload)
        {
            YT_TLOG_INFO("Received NBD_OPT_LIST client option");

            if (!payload.empty()) {
                WriteOptionErrorResponseOnNonemptyPayload(EClientOption::NBD_OPT_LIST);
                return;
            }

            for (const auto& [name, device] : Server_->ListDevices()) {
                WriteOptionResponse(EClientOption::NBD_OPT_LIST, EServerOptionReply::NBD_REP_SERVER, sizeof(ui32) + name.size());
                WritePod(HostToInet<ui32>(name.size()));
                WriteBuffer(TSharedRef::FromString(name));
            }

            WriteOptionResponse(EClientOption::NBD_OPT_LIST, EServerOptionReply::NBD_REP_ACK);
        }

        void HandleExportNameOption(const TSharedRef& payload)
        {
            auto name = ToString(payload);

            YT_TLOG_INFO("Received NBD_OPT_EXPORT_NAME client option")
                .With("Name", name);

            Device_ = Server_->GetDeviceOrThrow(name);
            Status_.Transform([&] (TStatus& status) {
                status.ExportName = name;
            });

            Logger.AddTag("DeviceName", name);

            auto flags =
                ETransmissionFlags::NBD_FLAG_HAS_FLAGS |
                ETransmissionFlags::NBD_FLAG_SEND_FLUSH |
                ETransmissionFlags::NBD_FLAG_SEND_FUA |
                ETransmissionFlags::NBD_FLAG_CAN_MULTI_CONN;
            if (Device_->IsReadOnly()) {
                flags |= ETransmissionFlags::NBD_FLAG_READ_ONLY;
            }
            if (Device_->IsTrimSupported()) {
                flags |= ETransmissionFlags::NBD_FLAG_SEND_TRIM;
            }

            if (auto error = Device_->GetError(); !error.IsOK()) {
                THROW_ERROR_EXCEPTION("Device %Qv has already failed", name)
                    .With(error);
            }

            TServerExportNameMessage message{
                .Size = HostToInet<ui64>(Device_->GetTotalSize()),
                .Flags = HostToInet(flags),
            };
            WritePod(message);

            DeviceErrorCallback_ = BIND(&TConnectionHandler::AbortConnection, MakeWeak(this));
            Device_->SubscribeError(DeviceErrorCallback_);
        }

        void WriteOptionErrorResponseOnNonemptyPayload(EClientOption option)
        {
            YT_TLOG_WARNING("Unexpected payload in client option")
                .With("Option", option);
            WriteOptionResponse(option, EServerOptionReply::NBD_REP_ERR_INVALID);
        }

        void WriteOptionResponse(EClientOption option, EServerOptionReply reply, ui32 length = 0)
        {
            TServerOptionMessage message{
                .Magic = HostToInet(TServerOptionMessage::ExpectedHostMagic),
                .Option = HostToInet(option),
                .Reply = HostToInet(reply),
                .Length = HostToInet<ui32>(length),
            };
            WritePod(message);
        }

        void HandleClientRequest(const TClientRequestMessage& message)
        {
            auto type = InetToHost(message.Type);
            auto cookie = InetToHost(message.Cookie);
            switch (type) {
                case ECommandType::NBD_CMD_READ:
                    TNbdProfilerCounters::Get()->GetCounter({}, "/server/request/cmd_read").Increment(1);
                    HandleClientReadRequest(message);
                    break;

                case ECommandType::NBD_CMD_WRITE:
                    TNbdProfilerCounters::Get()->GetCounter({}, "/server/request/cmd_write").Increment(1);
                    HandleClientWriteRequest(message);
                    break;

                case ECommandType::NBD_CMD_FLUSH:
                    TNbdProfilerCounters::Get()->GetCounter({}, "/server/request/cmd_flush").Increment(1);
                    HandleClientFlushRequest(message);
                    break;

                case ECommandType::NBD_CMD_TRIM:
                    TNbdProfilerCounters::Get()->GetCounter({}, "/server/request/cmd_trim").Increment(1);
                    HandleClientTrimRequest(message);
                    break;

                case ECommandType::NBD_CMD_DISC:
                    TNbdProfilerCounters::Get()->GetCounter({}, "/server/request/cmd_disc").Increment(1);
                    HandleClientDisconnectRequest(message);
                    break;

                default:
                    YT_TLOG_DEBUG("Received unknown client message")
                        .With("Type", type)
                        .WithFormat("Cookie", "%x", cookie);
                    WriteServerResponse(EServerError::NBD_EINVAL, cookie);
                    break;
            }
        }

        void HandleClientReadRequest(const TClientRequestMessage& message)
        {
            auto flags = InetToHost(message.Flags);
            auto cookie = InetToHost(message.Cookie);
            auto offset = InetToHost(message.Offset);
            auto length = InetToHost(message.Length);

            if (Server_->GetConfig()->TestOptions->SetErrorOnRead) {
                YT_TLOG_DEBUG("Set error on NBD_CMD_READ request")
                    .WithFormat("Cookie", "%x", cookie)
                    .With("Offset", offset)
                    .With("Length", length)
                    .With("Flags", flags);

                WriteServerResponse(EServerError::NBD_EIO, cookie);
                Device_->SetError(TError("Test error on NBD_CMD_READ"));
                return;
            }

            if (Server_->GetConfig()->TestOptions->AbortConnectionOnRead) {
                YT_TLOG_DEBUG("Abort connection on NBD_CMD_READ request")
                    .WithFormat("Cookie", "%x", cookie)
                    .With("Offset", offset)
                    .With("Length", length)
                    .With("Flags", flags);

                Abort_ = true;
                return;
            }

            // Compare without adding: offset is a client-supplied ui64, so offset + length wraps.
            auto deviceSize = static_cast<ui64>(Device_->GetTotalSize());
            if (offset > deviceSize || length > deviceSize - offset) {
                YT_TLOG_WARNING("Received an out-of-range NBD_CMD_READ request")
                    .WithFormat("Cookie", "%x", cookie)
                    .With("Offset", offset)
                    .With("Length", length)
                    .With("Size", Device_->GetTotalSize());
                WriteServerResponse(EServerError::NBD_EINVAL, cookie);
                return;
            }

            if (Server_->GetConfig()->TestOptions->SleepOnRead) {
                YT_TLOG_DEBUG("Sleep on NBD_CMD_READ request")
                    .WithFormat("Cookie", "%x", cookie)
                    .With("Offset", offset)
                    .With("Length", length)
                    .With("Duration", Server_->GetConfig()->TestOptions->SleepOnRead);

                TDelayedExecutor::WaitForDuration(*Server_->GetConfig()->TestOptions->SleepOnRead);
            }

            YT_TLOG_DEBUG("Started serving NBD_CMD_READ request")
                .WithFormat("Cookie", "%x", cookie)
                .With("Offset", offset)
                .With("Length", length)
                .With("Flags", flags);

            auto tagSet = TNbdProfilerCounters::MakeTagSet(Device_->GetProfileSensorTag());
            TEventTimerGuard readTimeGuard(
                TNbdProfilerCounters::Get()->GetTimer(
                    tagSet,
                    "/device/read_time"));

            TNbdProfilerCounters::Get()->GetCounter(
                tagSet,
                "/device/read_count")
                .Increment(1);

            Device_->Read(offset, length, {.Cookie = cookie})
                .Subscribe(
                    BIND([
                        weakThis = MakeWeak(this),
                        weakDevice = MakeWeak(Device_),
                        Logger = Logger,
                        tagSet = std::move(tagSet),
                        readTimeGuard = std::move(readTimeGuard),
                        cookie,
                        length
                    ] (const TErrorOr<TReadResponse>& result) mutable {
                        auto this_ = weakThis.Lock();
                        auto device = weakDevice.Lock();
                        if (!device) {
                            return;
                        }

                        auto duration = readTimeGuard.GetElapsedTime();
                        {
                            // Exclude response handling from device read latency.
                            auto guard = std::move(readTimeGuard);
                        }

                        if (!result.IsOK()) {
                            YT_TLOG_WARNING("NBD_CMD_READ request failed")
                                .WithFormat("Cookie", "%x", cookie)
                                .With("Duration", duration)
                                .With(result);

                            TNbdProfilerCounters::Get()->GetCounter(
                                tagSet,
                                "/device/read_errors")
                                .Increment(1);

                            if (this_) {
                                this_->WriteServerResponse(EServerError::NBD_EIO, cookie);
                            }
                            device->SetError(result);
                            return;
                        }

                        TNbdProfilerCounters::Get()->GetCounter(
                            tagSet,
                            "/device/read_bytes")
                            .Increment(length);

                        const auto& response = result.Value();

                        YT_TLOG_DEBUG("Finished serving NBD_CMD_READ request")
                            .WithFormat("Cookie", "%x", cookie)
                            .With("ShouldStopUsingDevice", response.ShouldStopUsingDevice)
                            .With("Duration", duration);

                        const auto& payload = response.Data;
                        YT_VERIFY(payload.size() == length);
                        if (this_) {
                            this_->WriteServerResponse(EServerError::NBD_OK, cookie, payload);
                        }

                        if (response.ShouldStopUsingDevice) {
                            device->SetError(TError("Stop using device"));
                        }
                    }));
        }

        void HandleClientWriteRequest(const TClientRequestMessage& message)
        {
            auto flags = InetToHost(message.Flags);
            auto cookie = InetToHost(message.Cookie);
            auto offset = InetToHost(message.Offset);
            auto length = InetToHost(message.Length);
            auto payload = ReadBuffer(length);

            if (Server_->GetConfig()->TestOptions->SetErrorOnWrite) {
                YT_TLOG_DEBUG("Set error on NBD_CMD_WRITE request")
                    .WithFormat("Cookie", "%x", cookie)
                    .With("Offset", offset)
                    .With("Length", length)
                    .With("Flags", flags);

                WriteServerResponse(EServerError::NBD_EIO, cookie);
                Device_->SetError(TError("Test error on NBD_CMD_WRITE"));
                return;
            }

            if (Server_->GetConfig()->TestOptions->AbortConnectionOnWrite) {
                YT_TLOG_DEBUG("Abort connection on NBD_CMD_WRITE request")
                    .WithFormat("Cookie", "%x", cookie)
                    .With("Offset", offset)
                    .With("Length", length)
                    .With("Flags", flags);

                Abort_ = true;
                return;
            }

            // Compare without adding: offset is a client-supplied ui64, so offset + length wraps.
            auto deviceSize = static_cast<ui64>(Device_->GetTotalSize());
            if (offset > deviceSize || length > deviceSize - offset) {
                YT_TLOG_WARNING("Received an out-of-range NBD_CMD_WRITE request")
                    .WithFormat("Cookie", "%x", cookie)
                    .With("Offset", offset)
                    .With("Length", length)
                    .With("Size", Device_->GetTotalSize());
                WriteServerResponse(EServerError::NBD_ENOSPC, cookie);
                return;
            }

            if (Device_->IsReadOnly()) {
                YT_TLOG_WARNING("Received NBD_CMD_WRITE request for a read-only device")
                    .WithFormat("Cookie", "%x", cookie);
                WriteServerResponse(EServerError::NBD_EPERM, cookie);
                return;
            }

            if (Server_->GetConfig()->TestOptions->SleepOnWrite) {
                YT_TLOG_DEBUG("Sleep on NBD_CMD_WRITE request")
                    .WithFormat("Cookie", "%x", cookie)
                    .With("Offset", offset)
                    .With("Length", length)
                    .With("Duration", Server_->GetConfig()->TestOptions->SleepOnWrite);

                TDelayedExecutor::WaitForDuration(*Server_->GetConfig()->TestOptions->SleepOnWrite);
            }

            YT_TLOG_DEBUG("Started serving NBD_CMD_WRITE request")
                .WithFormat("Cookie", "%x", cookie)
                .With("Offset", offset)
                .With("Length", length)
                .With("Flags", flags);

            TWriteOptions options;
            options.Cookie = cookie;
            if (Any(flags & ECommandFlags::NBD_CMD_FLAG_FUA)) {
                options.Flush = true;
            }

            auto tagSet = TNbdProfilerCounters::MakeTagSet(Device_->GetProfileSensorTag());
            TEventTimerGuard writeTimeGuard(
                TNbdProfilerCounters::Get()->GetTimer(
                    tagSet,
                    "/device/write_time"));

            TNbdProfilerCounters::Get()->GetCounter(
                tagSet,
                "/device/write_count")
                .Increment(1);

            Device_->Write(offset, payload, options)
                .Subscribe(
                    BIND([
                        weakThis = MakeWeak(this),
                        weakDevice = MakeWeak(Device_),
                        Logger = Logger,
                        tagSet = std::move(tagSet),
                        writeTimeGuard = std::move(writeTimeGuard),
                        cookie,
                        length
                    ] (const TErrorOr<TWriteResponse>& result) mutable {
                        auto this_ = weakThis.Lock();
                        auto device = weakDevice.Lock();
                        if (!device) {
                            return;
                        }

                        auto duration = writeTimeGuard.GetElapsedTime();
                        {
                            // Exclude response handling from device write latency.
                            auto guard = std::move(writeTimeGuard);
                        }

                        if (!result.IsOK()) {
                            YT_TLOG_WARNING("NBD_CMD_WRITE request failed")
                                .WithFormat("Cookie", "%x", cookie)
                                .With("Duration", duration)
                                .With(result);

                            TNbdProfilerCounters::Get()->GetCounter(
                                tagSet,
                                "/device/write_errors")
                                .Increment(1);

                            if (this_) {
                                this_->WriteServerResponse(EServerError::NBD_EIO, cookie);
                            }
                            device->SetError(result);
                            return;
                        }

                        TNbdProfilerCounters::Get()->GetCounter(
                            tagSet,
                            "/device/write_bytes")
                            .Increment(length);

                        const auto& response = result.Value();

                        YT_TLOG_DEBUG("Finished serving NBD_CMD_WRITE request")
                            .WithFormat("Cookie", "%x", cookie)
                            .With("ShouldStopUsingDevice", response.ShouldStopUsingDevice)
                            .With("Duration", duration);

                        if (this_) {
                            this_->WriteServerResponse(EServerError::NBD_OK, cookie);
                        }

                        if (response.ShouldStopUsingDevice) {
                            device->SetError(TError("Stop using device"));
                        }
                    }));
        }

        void HandleClientFlushRequest(const TClientRequestMessage& message)
        {
            auto flags = InetToHost(message.Flags);
            auto cookie = InetToHost(message.Cookie);
            auto offset = InetToHost(message.Offset);
            auto length = InetToHost(message.Length);

            if (offset != 0) {
                YT_TLOG_WARNING("Nonzero offset in NBD_CMD_FLUSH request");
                WriteServerResponse(EServerError::NBD_EINVAL, cookie);
                return;
            }

            if (length != 0) {
                YT_TLOG_WARNING("Nonzero length in NBD_CMD_FLUSH request");
                WriteServerResponse(EServerError::NBD_EINVAL, cookie);
                return;
            }

            YT_TLOG_DEBUG("Started serving NBD_CMD_FLUSH request")
                .WithFormat("Cookie", "%x", cookie)
                .With("Flags", flags);

            TEventTimerGuard flushTimeGuard(
                TNbdProfilerCounters::Get()->GetTimer(
                    TNbdProfilerCounters::MakeTagSet(Device_->GetProfileSensorTag()),
                    "/device/flush_time"));

            TNbdProfilerCounters::Get()->GetCounter(
                TNbdProfilerCounters::MakeTagSet(Device_->GetProfileSensorTag()),
                "/device/flush_count")
                .Increment(1);

            Device_->Flush({.Cookie = cookie})
                .Subscribe(
                    BIND([=, flushTimeGuard = std::move(flushTimeGuard), this, this_ = MakeStrong(this)] (const TError& error) mutable {
                        auto duration = flushTimeGuard.GetElapsedTime();
                        {
                            // Destroy flushTimeGuard to finalize flush time.
                            auto guard = std::move(flushTimeGuard);
                        }

                        if (!error.IsOK()) {
                            YT_TLOG_WARNING("NBD_CMD_FLUSH request failed")
                                .WithFormat("Cookie", "%x", cookie)
                                .With("Duration", duration)
                                .With(error);
                            WriteServerResponse(EServerError::NBD_EIO, cookie);
                            return;
                        }

                        YT_TLOG_DEBUG("Finished serving NBD_CMD_FLUSH request")
                            .WithFormat("Cookie", "%x", cookie)
                            .With("Duration", duration);

                        WriteServerResponse(EServerError::NBD_OK, cookie);
                    }));
        }

        void HandleClientTrimRequest(const TClientRequestMessage& message)
        {
            auto flags = InetToHost(message.Flags);
            auto cookie = InetToHost(message.Cookie);
            auto offset = InetToHost(message.Offset);
            auto length = InetToHost(message.Length);

            // Compare without adding: offset is a client-supplied ui64, so offset + length wraps.
            auto deviceSize = static_cast<ui64>(Device_->GetTotalSize());
            if (offset > deviceSize || length > deviceSize - offset) {
                YT_TLOG_WARNING("Received an out-of-range NBD_CMD_TRIM request")
                    .WithFormat("Cookie", "%x", cookie)
                    .With("Offset", offset)
                    .With("Length", length)
                    .With("Size", Device_->GetTotalSize());
                WriteServerResponse(EServerError::NBD_EINVAL, cookie);
                return;
            }

            if (!Device_->IsTrimSupported()) {
                YT_TLOG_WARNING("Received NBD_CMD_TRIM request for a device that does not support trim")
                    .WithFormat("Cookie", "%x", cookie);
                WriteServerResponse(EServerError::NBD_EINVAL, cookie);
                return;
            }

            if (Device_->IsReadOnly()) {
                YT_TLOG_WARNING("Received NBD_CMD_TRIM request for a read-only device")
                    .WithFormat("Cookie", "%x", cookie);
                WriteServerResponse(EServerError::NBD_EPERM, cookie);
                return;
            }

            YT_TLOG_DEBUG("Started serving NBD_CMD_TRIM request")
                .WithFormat("Cookie", "%x", cookie)
                .With("Offset", offset)
                .With("Length", length)
                .With("Flags", flags);

            TEventTimerGuard trimTimeGuard(
                TNbdProfilerCounters::Get()->GetTimer(
                    TNbdProfilerCounters::MakeTagSet(Device_->GetProfileSensorTag()),
                    "/device/trim_time"));

            TNbdProfilerCounters::Get()->GetCounter(
                TNbdProfilerCounters::MakeTagSet(Device_->GetProfileSensorTag()),
                "/device/trim_count")
                .Increment(1);

            Device_->Trim(offset, length, {.Cookie = cookie})
                .Subscribe(
                    BIND([=, trimTimeGuard = std::move(trimTimeGuard), this, this_ = MakeStrong(this)] (const TError& error) mutable {
                        auto duration = trimTimeGuard.GetElapsedTime();
                        {
                            // Destroy trimTimeGuard to finalize trim time.
                            auto guard = std::move(trimTimeGuard);
                        }

                        if (!error.IsOK()) {
                            YT_TLOG_WARNING("NBD_CMD_TRIM request failed")
                                .WithFormat("Cookie", "%x", cookie)
                                .With("Duration", duration)
                                .With(error);

                            TNbdProfilerCounters::Get()->GetCounter(
                                TNbdProfilerCounters::MakeTagSet(Device_->GetProfileSensorTag()),
                                "/device/trim_errors")
                                .Increment(1);

                            WriteServerResponse(EServerError::NBD_EIO, cookie);
                            return;
                        }

                        TNbdProfilerCounters::Get()->GetCounter(
                            TNbdProfilerCounters::MakeTagSet(Device_->GetProfileSensorTag()),
                            "/device/trim_bytes")
                            .Increment(length);

                        YT_TLOG_DEBUG("Finished serving NBD_CMD_TRIM request")
                            .WithFormat("Cookie", "%x", cookie)
                            .With("Duration", duration);

                        WriteServerResponse(EServerError::NBD_OK, cookie);
                    }));
        }

        void HandleClientDisconnectRequest(const TClientRequestMessage& /*message*/)
        {
            YT_TLOG_INFO("Received NBD_CMD_DISC request, closing connection");

            Abort_ = true;
        }

        // The device is permanently dead. The kernel NBD client does not close its end
        // after EIO, so the handler fiber parked in ReadPod() has to be failed explicitly.
        //
        // The abort is delayed so the queued error replies have time to reach the socket —
        // a reply's slot on ResponseInvoker_ may itself sit behind a WriteBuffer() blocked
        // on a client that stopped reading. Connection abort is thread-safe, so it needs no
        // sequencing through the invoker.
        void AbortConnection(const TError& error)
        {
            YT_TLOG_INFO("Aborting connection due to device error")
                .With(error);

            Abort_ = true;

            TDelayedExecutor::Submit(
                BIND([this, this_ = MakeStrong(this)] {
                    YT_TLOG_DEBUG("Connection abort delay elapsed, aborting connection");
                    YT_UNUSED_FUTURE(Connection_->Abort());
                }),
                ConnectionAbortDelay);
        }

        void WriteServerResponse(EServerError error, ui64 cookie, TSharedRef payload = {})
        {
            ResponseInvoker_->Invoke(
                BIND([=, this, this_ = MakeStrong(this), payload = std::move(payload)] {
                    try {
                        TServerResponseMessage message{
                            .Magic = HostToInet(TServerResponseMessage::ExpectedHostMagic),
                            .Error = HostToInet(error),
                            .Cookie = HostToInet(cookie),
                        };
                        WritePod(message);

                        if (payload) {
                            WriteBuffer(payload);
                        }
                    } catch (const std::exception& ex) {
                        THROW_ERROR_EXCEPTION("Failed to write server response")
                            .With("cookie", cookie).With(ex);
                    }
                }));
        }

        template <class T>
        void WritePod(const T& pod) requires std::is_trivially_copyable_v<T>
        {
            auto buffer = TSharedMutableRef::Allocate<TNbdNetworkBufferTag>(
                sizeof(T),
                {.InitializeStorage = false});
            std::memcpy(buffer.Begin(), &pod, sizeof(T));
            WriteBuffer(buffer);
        }

        void WriteBuffer(const TSharedRef& buffer)
        {
            auto error = WaitFor(Connection_->Write(buffer));
            if (!error.IsOK()) {
                // WriteBuffer might be called asynchronously so abort connection gracefully (don't throw).
                YT_TLOG_WARNING("Failed to write buffer, aborting connection")
                    .With(error);
                Abort_ = true;
            }
        }

        TSharedRef ReadBuffer(size_t size)
        {
            auto buffer = TSharedMutableRef::Allocate<TNbdNetworkBufferTag>(size, {.InitializeStorage = false});
            for (size_t offset = 0; offset < size; ) {
                auto readSize = WaitFor(Connection_->Read(buffer.Slice(offset, size)))
                    .ValueOrThrow();

                YT_VERIFY(readSize >= 0);
                if (readSize == 0) {
                    // The connection has been closed by the peer.
                    std::string strTagSet;
                    NProfiling::TTagSet tagSet;
                    if (Device_) {
                        strTagSet = Device_->GetProfileSensorTag();
                        tagSet = TNbdProfilerCounters::MakeTagSet(strTagSet);

                        YT_TLOG_DEBUG("Connection has been closed by the peer")
                            .With("Abort", Abort_)
                            .With("DeviceDescription", Device_->GetDescription())
                            .With(Device_->GetError());
                    }
                    TNbdProfilerCounters::Get()->GetCounter(tagSet, "/server/request/zero_read_buffer").Increment(1);
                    THROW_ERROR_EXCEPTION("Read returned zero bytes")
                        .With("device_tag", strTagSet);
                }

                offset += readSize;
            }
            return buffer;
        }

        template <class T>
        T ReadPod()
        {
            auto buffer = ReadBuffer(sizeof(T));
            T pod;
            std::copy(buffer.Begin(), buffer.End(), reinterpret_cast<char*>(&pod));
            return pod;
        }
    };

    void AcceptConnection()
    {
        Listener_->Accept().Subscribe(
            BIND(&TNbdServer::OnConnectionAccepted, MakeWeak(this))
                .Via(Invoker_));
    }

    void OnConnectionAccepted(const TErrorOr<IConnectionPtr>& connectionOrError)
    {
        if (!connectionOrError.IsOK()) {
            TNbdProfilerCounters::Get()->GetCounter(NProfiling::TTagSet({{"status", "failure"}}), "/server/connection/accepted").Increment(1);
            YT_TLOG_INFO("Error accepting connection")
                .With(connectionOrError);
            return;
        }

        TNbdProfilerCounters::Get()->GetCounter(NProfiling::TTagSet({{"status", "success"}}), "/server/connection/accepted").Increment(1);

        AcceptConnection();

        const auto& connection = connectionOrError.Value();
        auto handler = New<TConnectionHandler>(this, connection);
        RegisterConnection(handler);
        handler->Run();
    }

    void RegisterConnection(const TConnectionHandlerPtr& handler)
    {
        auto guard = WriterGuard(IdToConnectionLock_);
        EmplaceOrCrash(IdToConnection_, handler->GetConnectionId(), MakeWeak(handler));
    }

    void UnregisterConnection(TConnectionId connectionId)
    {
        auto guard = WriterGuard(IdToConnectionLock_);
        EraseOrCrash(IdToConnection_, connectionId);
    }

    class TConnectionOrchidService
        : public TVirtualMapBase
    {
    public:
        explicit TConnectionOrchidService(TWeakPtr<TNbdServer> owner)
            : Owner_(std::move(owner))
        { }

        std::vector<std::string> GetKeys(i64 limit) const override
        {
            std::vector<std::string> keys;
            if (auto owner = Owner_.Lock()) {
                auto guard = ReaderGuard(owner->IdToConnectionLock_);
                for (const auto& [id, _] : owner->IdToConnection_) {
                    if (std::ssize(keys) >= limit) {
                        break;
                    }
                    keys.push_back(ToString(id));
                }
            }
            return keys;
        }

        i64 GetSize() const override
        {
            if (auto owner = Owner_.Lock()) {
                auto guard = ReaderGuard(owner->IdToConnectionLock_);
                return std::ssize(owner->IdToConnection_);
            }
            return 0;
        }

        IYPathServicePtr FindItemService(const std::string& key) const override
        {
            auto owner = Owner_.Lock();
            if (!owner) {
                return nullptr;
            }

            auto connectionId = TConnectionId::FromString(key);

            TConnectionHandlerPtr handler;
            {
                auto guard = ReaderGuard(owner->IdToConnectionLock_);
                auto it = owner->IdToConnection_.find(connectionId);
                if (it == owner->IdToConnection_.end()) {
                    return nullptr;
                }
                handler = it->second.Lock();
            }
            return handler ? handler->GetOrchidService() : nullptr;
        }

    private:
        const TWeakPtr<TNbdServer> Owner_;
    };

    class TDeviceOrchidService
        : public TVirtualMapBase
    {
    public:
        explicit TDeviceOrchidService(TWeakPtr<TNbdServer> owner)
            : Owner_(std::move(owner))
        { }

        std::vector<std::string> GetKeys(i64 limit) const override
        {
            std::vector<std::string> keys;
            if (auto owner = Owner_.Lock()) {
                auto guard = ReaderGuard(owner->NameToDeviceLock_);
                for (const auto& [name, _] : owner->NameToDevice_) {
                    if (std::ssize(keys) >= limit) {
                        break;
                    }
                    keys.push_back(name);
                }
            }
            return keys;
        }

        i64 GetSize() const override
        {
            if (auto owner = Owner_.Lock()) {
                auto guard = ReaderGuard(owner->NameToDeviceLock_);
                return std::ssize(owner->NameToDevice_);
            }
            return 0;
        }

        IYPathServicePtr FindItemService(const std::string& key) const override
        {
            auto owner = Owner_.Lock();
            if (!owner) {
                return nullptr;
            }
            auto device = owner->FindDevice(key);
            return device ? device->GetOrchidService() : nullptr;
        }

    private:
        const TWeakPtr<TNbdServer> Owner_;
    };

    IYPathServicePtr CreateOrchidService()
    {
        // Non-opaque so a wholesale get (e.g. /status) expands the whole tree.
        auto connections = New<TConnectionOrchidService>(MakeWeak(this));
        connections->SetOpaque(false);

        auto devices = New<TDeviceOrchidService>(MakeWeak(this));
        devices->SetOpaque(false);

        return CreateCompositeMapService()
            ->SetOpaque(false)
            ->AddChildren(BIND(&TNbdServer::BuildInfoOrchid, MakeWeak(this)))
            ->AddChild("connections", std::move(connections))
            ->AddChild("devices", std::move(devices));
    }

    void BuildInfoOrchid(IYsonConsumer* consumer) const
    {
        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("server_id").Value(ServerId_)
                .Item("address").Value(Address_)
            .EndMap();
    }
};

DEFINE_REFCOUNTED_TYPE(TNbdServer)

////////////////////////////////////////////////////////////////////////////////

std::atomic<int> TNbdServer::NbdServerCount_;

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

INbdServerPtr CreateNbdServer(
    TNbdServerConfigPtr config,
    IPollerPtr poller,
    IInvokerPtr invoker)
{
    auto server = New<TNbdServer>(
        std::move(config),
        std::move(poller),
        std::move(invoker));
    server->Start();
    return server;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NNbd
