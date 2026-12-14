#include "master_connector.h"

#include "private.h"

#include "bootstrap.h"
#include "helpers.h"

#include <yt/yt/server/lib/cypress_proxy/config.h>

#include <yt/yt/server/lib/api_service/proxy_coordinator.h>

#include <yt/yt/server/lib/sequoia/cypress_proxy_tracker_service_proxy.h>

#include <yt/yt/server/lib/sequoia/proto/cypress_proxy_tracker.pb.h>

#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/sequoia_client/sequoia_reign.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/net/address.h>
#include <yt/yt/core/net/local_address.h>

#include <yt/yt/build/build.h>

#include <library/cpp/yt/system/atomic_object.h>

namespace NYT::NCypressProxy {

using namespace NApi;
using namespace NConcurrency;
using namespace NHydra;
using namespace NNet;
using namespace NObjectClient;
using namespace NYT::NRpcProxy;
using namespace NSequoiaClient;
using namespace NSequoiaServer;
using namespace NThreading;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = CypressProxyLogger;

////////////////////////////////////////////////////////////////////////////////

class TMasterConnector
    : public IMasterConnector
{
public:
    TMasterConnector(
        IBootstrap* bootstrap,
        IProxyCoordinatorPtr proxyCoordinator)
        : Bootstrap_(bootstrap)
        , ProxyCoordinator_(std::move(proxyCoordinator))
        , SelfAddress_(
            BuildServiceAddress(
                GetLocalHostName(),
                Bootstrap_->GetConfig()->RpcPort))
        , Executor_(New<TPeriodicExecutor>(
            Bootstrap_->GetControlInvoker(),
            BIND(&TMasterConnector::Heartbeat, MakeWeak(this)),
            Bootstrap_->GetConfig()->HeartbeatPeriod))
        , RegistrationError_(TError(NRpc::EErrorCode::Unavailable, "Cypress proxy is not registered"))
    {
        ProxyCoordinator_->SetAvailableState(false);
    }

    void Start() override
    {
        Executor_->Start();
        Executor_->ScheduleOutOfBand();
    }

    bool IsUp() const override
    {
        return RegistrationError_.Read([] (const TError& error) {
            return
                error.IsOK() ||
                error.FindMatching(NSequoiaClient::EErrorCode::InvalidSequoiaReign);
        });
    }

    void ValidateRegistration() const override
    {
        RegistrationError_.Read([] (const TError& error) {
            error.ThrowOnError();
        });
    }

    TReign GetMasterReign() const override
    {
        return MasterReign_.Load();
    }

    int GetMaxCopiableSubtreeSize() const override
    {
        return MaxCopiableSubtreeSize_.Load();
    }

    std::shared_ptr<const std::vector<std::string>> GetSupportedInheritableAttributeKeys() const override
    {
        return SupportedInheritableAttributeKeys_.Load();
    }

    std::shared_ptr<const std::vector<std::string>> GetSupportedInheritableDuringCopyAttributeKeys() const override
    {
        return SupportedInheritableDuringCopyAttributeKeys_.Load();
    }

    TSequoiaTransactionFeatures GetSequoiaTransactionFeatures() const override
    {
        return SequoiaTransactionFeatures_.Load();
    }

private:
    IBootstrap* const Bootstrap_;
    const IProxyCoordinatorPtr ProxyCoordinator_;
    const std::string SelfAddress_;
    const TPeriodicExecutorPtr Executor_;

    TAtomicObject<TError> RegistrationError_;
    TAtomicObject<TReign> MasterReign_;
    TAtomicObject<int> MaxCopiableSubtreeSize_;
    TAtomicObject<std::shared_ptr<const std::vector<std::string>>> SupportedInheritableAttributeKeys_;
    TAtomicObject<std::shared_ptr<const std::vector<std::string>>> SupportedInheritableDuringCopyAttributeKeys_;
    TAtomicObject<TSequoiaTransactionFeatures> SequoiaTransactionFeatures_;

    void Heartbeat()
    {
        auto connection = Bootstrap_->GetNativeConnection();
        auto channel = connection->GetMasterChannelOrThrow(
            EMasterChannelKind::Leader,
            PrimaryMasterCellTagSentinel);
        auto proxy = TCypressProxyTrackerServiceProxy(std::move(channel));
        auto request = proxy.Heartbeat();

        auto heartbeatPeriod = Bootstrap_->GetConfig()->HeartbeatPeriod;
        request->set_heartbeat_period(ToProto(heartbeatPeriod));
        request->set_address(SelfAddress_);
        request->set_sequoia_reign(ToProto(GetCurrentSequoiaReign()));
        request->set_version(GetVersion());

        auto rspOrError = WaitFor(request->Invoke());
        if (!rspOrError.IsOK()) {
            ProxyCoordinator_->SetAvailableState(false);

            YT_TLOG_EVENT(
                Logger,
                Bootstrap_->IsSequoiaEnabled() && rspOrError.FindMatching(NSequoiaClient::EErrorCode::InvalidSequoiaReign)
                    ? NLogging::ELogLevel::Alert
                    : NLogging::ELogLevel::Error,
                "Failed to send heartbeat")
                .With("CurrentSequoiaReign", GetCurrentSequoiaReign())
                .With("Version", GetVersion());

            auto error = WrapCypressProxyRegistrationError(std::move(rspOrError));

            RegistrationError_.Store(std::move(error));
            MasterReign_.Store(0);
            MaxCopiableSubtreeSize_.Store(0);
            SupportedInheritableAttributeKeys_.Store(std::make_shared<std::vector<std::string>>());
            SupportedInheritableDuringCopyAttributeKeys_.Store(std::make_shared<std::vector<std::string>>());
            SequoiaTransactionFeatures_.Store(TSequoiaTransactionFeatures{});

            return;
        }

        auto rsp = rspOrError.Value();
        auto reign = rsp->master_reign();
        MasterReign_.Store(reign);
        MaxCopiableSubtreeSize_.Store(rsp->limits().max_copiable_subtree_size());
        if (rsp->has_supported_inheritable_attributes()) {
            const auto& supportedInheritableAttributes = rsp->supported_inheritable_attributes();
            SupportedInheritableAttributeKeys_.Store(std::make_shared<const std::vector<std::string>>(
                NYT::FromProto<std::vector<std::string>>(supportedInheritableAttributes.inheritable_attribute_keys())));
            SupportedInheritableDuringCopyAttributeKeys_.Store(std::make_shared<const std::vector<std::string>>(
                NYT::FromProto<std::vector<std::string>>(supportedInheritableAttributes.inheritable_during_copy_attribute_keys())));
        }

        TSequoiaTransactionFeatures features;
        if (rsp->has_sequoia_transaction_features()) {
            features = NYT::FromProto<TSequoiaTransactionFeatures>(rsp->sequoia_transaction_features());
        }

        auto oldFeatures = SequoiaTransactionFeatures_.Exchange(features);
        if (oldFeatures != features) {
            YT_TLOG_DEBUG("Sequoia transaction features updated")
                .With("OldSequoiaTransactionFeatures", oldFeatures)
                .With("NewSequoiaTransactionFeatures", features);
        }

        if (!RegistrationError_.Exchange(TError{}).IsOK()) {
            YT_TLOG_DEBUG("Cypress proxy registered at primary master")
                .With("MasterReign", reign);
        }

        ProxyCoordinator_->SetAvailableState(true);
    }
};

////////////////////////////////////////////////////////////////////////////////

IMasterConnectorPtr CreateMasterConnector(
    IBootstrap* bootstrap,
    IProxyCoordinatorPtr proxyCoordinator)
{
    return New<TMasterConnector>(bootstrap, std::move(proxyCoordinator));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressProxy
