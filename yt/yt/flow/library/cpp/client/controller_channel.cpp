#include "controller_channel.h"

#include <yt/yt/core/bus/tcp/client.h>
#include <yt/yt/core/bus/tcp/config.h>

#include <yt/yt/core/crypto/config.h>

#include <yt/yt/core/misc/sync_expiring_cache.h>

#include <yt/yt/core/rpc/bus/channel.h>

#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <util/string/ascii.h>

#include <atomic>

namespace NYT::NFlow {

using namespace NRpc;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

class TCachedControllerChannel
    : public TRefCounted
{
public:
    const IChannelPtr Channel;

    std::atomic<bool> Terminated = false;

    explicit TCachedControllerChannel(IChannelPtr channel)
        : Channel(std::move(channel))
    { }
};

DEFINE_REFCOUNTED_TYPE(TCachedControllerChannel)

using TCachedControllerChannelPtr = TIntrusivePtr<TCachedControllerChannel>;

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

NYT::NBus::NTcp::TBusClientConfigPtr CreateControllerChannelConfig(
    const std::string& address,
    const std::optional<std::string>& certificatePem,
    const NYT::NBus::NTcp::TBusConfigPtr& busClientConfig)
{
    // Mirrors #TTcpBusChannelFactory so that the cluster-wide bus settings still apply.
    auto config = NYT::NBus::NTcp::TBusClientConfig::CreateTcp(address);
    config->Load(ConvertToYsonString(busClientConfig), /*postprocess*/ true, /*setDefaults*/ false);

    if (certificatePem && config->EncryptionMode != NYT::NBus::EEncryptionMode::Disabled) {
        auto certificateAuthority = New<NCrypto::TPemBlobConfig>();
        certificateAuthority->Value = *certificatePem;
        config->CertificateAuthority = std::move(certificateAuthority);
        // The controller certificate identifies its own published address.
        config->PeerAlternativeHostName.reset();
        // A separate verification store would override the published certificate.
        std::erase_if(config->SslConfigurationCommands, [] (const NCrypto::TSslContextCommandPtr& command) {
            return AsciiEqualsIgnoreCase(command->Name, "VerifyCAFile") ||
                AsciiEqualsIgnoreCase(command->Name, "VerifyCAPath") ||
                AsciiEqualsIgnoreCase(command->Name, "VerifyCAStore");
        });
    }

    return config;
}

////////////////////////////////////////////////////////////////////////////////

class TControllerChannelCache::TImpl
{
public:
    TImpl(TDuration idleChannelTtl, IInvokerPtr invoker, IMemoryUsageTrackerPtr memoryUsageTracker)
        : Cache_(New<TSyncExpiringCache<std::string, TCachedControllerChannelPtr>>(
            idleChannelTtl,
            std::move(invoker)))
        , MemoryUsageTracker_(std::move(memoryUsageTracker))
        , IdleChannelTtl_(idleChannelTtl)
    { }

    IChannelPtr GetChannel(NYT::NBus::NTcp::TBusClientConfigPtr config, TDuration idleChannelTtl)
    {
        auto key = ConvertToYsonString(config).ToString();
        auto guard = Guard(SpinLock_);

        if (IdleChannelTtl_ != idleChannelTtl) {
            Cache_->SetExpirationTimeout(idleChannelTtl);
            IdleChannelTtl_ = idleChannelTtl;
        }

        if (auto entry = Cache_->Find(key); entry && !(*entry)->Terminated.load()) {
            Cache_->Put(key, *entry);
            return (*entry)->Channel;
        }

        auto entry = New<TCachedControllerChannel>(NRpc::NBus::CreateBusChannel(
            NYT::NBus::NTcp::CreateBusClient(
                std::move(config),
                NYT::NBus::NTcp::GetYTPacketTranscoderFactory(),
                MemoryUsageTracker_),
            MemoryUsageTracker_));
        entry->Channel->SubscribeTerminated(BIND([weakEntry = MakeWeak(entry)] (const TError& /*error*/) {
            if (auto entry = weakEntry.Lock()) {
                entry->Terminated.store(true);
            }
        }));
        Cache_->Put(key, entry);
        return entry->Channel;
    }

private:
    const TIntrusivePtr<TSyncExpiringCache<std::string, TCachedControllerChannelPtr>> Cache_;

    const IMemoryUsageTrackerPtr MemoryUsageTracker_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, SpinLock_);
    TDuration IdleChannelTtl_;
};

////////////////////////////////////////////////////////////////////////////////

TControllerChannelCache::TControllerChannelCache(
    TDuration idleChannelTtl,
    IInvokerPtr invoker,
    IMemoryUsageTrackerPtr memoryUsageTracker)
    : Impl_(std::make_unique<TImpl>(idleChannelTtl, std::move(invoker), std::move(memoryUsageTracker)))
{ }

TControllerChannelCache::~TControllerChannelCache() = default;

IChannelPtr TControllerChannelCache::GetChannel(
    const std::string& address,
    const std::optional<std::string>& certificatePem,
    const NYT::NBus::NTcp::TBusConfigPtr& busClientConfig,
    TDuration idleChannelTtl)
{
    return Impl_->GetChannel(
        CreateControllerChannelConfig(address, certificatePem, busClientConfig),
        idleChannelTtl);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
