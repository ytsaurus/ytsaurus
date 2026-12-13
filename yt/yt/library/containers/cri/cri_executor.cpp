#include "cri_executor.h"
#include "private.h"

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/rpc/grpc/channel.h>

#include <yt/yt/core/rpc/retrying_channel.h>

#include <yt/yt/core/misc/backoff_strategy.h>
#include <yt/yt/core/misc/error.h>
#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/proc.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/library/re2/re2.h>

#include <tuple>

namespace NYT::NContainers::NCri {

using namespace NRpc;
using namespace NRpc::NGrpc;
using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

constexpr size_t AbbreviatedIdLength = 16;

void FormatValue(TStringBuilderBase* builder, const TCriDescriptor& descriptor, TStringBuf /*spec*/)
{
    builder->AppendFormat("%v (%v)", descriptor.Id.substr(0, AbbreviatedIdLength), descriptor.Name);
}

void FormatValue(TStringBuilderBase* builder, const TCriPodDescriptor& descriptor, TStringBuf /*spec*/)
{
    builder->AppendFormat("%v (%s)", descriptor.Id.substr(0, AbbreviatedIdLength), descriptor.Name);
}

void FormatValue(TStringBuilderBase* builder, const TCriImageDescriptor& descriptor, TStringBuf /*spec*/)
{
    builder->AppendString(descriptor.Image);
    if (!descriptor.Id.empty()) {
        builder->AppendFormat(" id=%v", descriptor.Id.substr(0, AbbreviatedIdLength));
    }
}

static TError DecodeExitCode(int exitCode, const std::string& reason)
{
    if (exitCode == 0) {
        return TError();
    }

    // Common bash notation for signals: 128 + signal
    if (exitCode > 128) {
        int signalNumber = exitCode - 128;
        return TError(
            EProcessErrorCode::Signal,
            "Process terminated by signal %v",
            signalNumber)
            .With("signal", signalNumber)
            .With("reason", reason)
            .With("oom_killed", reason == "OOMKilled");
    }

    // TODO(khkebnikov) check these
    // 125 - container failed to run
    // 126 - non executable
    // 127 - command not found
    // 128 - invalid exit code
    // 255 - exit code out of range

    return TError(
        EProcessErrorCode::NonZeroExitCode,
        "Process exited with code %v",
        exitCode)
        .With("exit_code", exitCode)
        .With("reason", reason);
}

bool IsContainerNotStoppedError(const TError& error)
{
    // Workaround for containerd stopContainer races (internal/cri/server/container_stop.go):
    // 1) If a container is still CREATED/STARTING when StopContainer runs, stopContainer
    //    returns nil without stopping it; an in-flight StartContainer can then move it to
    //    RUNNING before RemoveContainer runs.
    // 2) If a container exits concurrently right before StopContainer, Task() returns
    //    ErrNotFound and stopContainer returns nil without waiting for containerd's async
    //    exit monitor to flip Status to EXITED.
    // Retrying RemoveContainer alone cannot resolve case (1); CleanPodSandbox must re-run
    // StopContainer before retrying RemoveContainer.
    static const re2::RE2 ContainerNotStoppedPattern(
        "^failed to set removing state for container .*: "
        "(container is still running, to stop first|container state is unknown, to stop first)");
    if (error.GetCode() == NYT::EErrorCode::Generic &&
        re2::RE2::PartialMatch(error.GetMessage(), ContainerNotStoppedPattern))
    {
        return true;
    }
    if (error.GetCode() == NRpc::EErrorCode::Unavailable) {
        for (const auto& innerError : error.InnerErrors()) {
            if (IsContainerNotStoppedError(innerError)) {
                return true;
            }
        }
    }
    return false;
}

////////////////////////////////////////////////////////////////////////////////

class TCriProcess
    : public TProcessBase
{
public:
    TCriProcess(
        const std::string& path,
        ICriExecutorPtr executor,
        TCriContainerSpecPtr containerSpec,
        TCriPodDescriptorPtr podDescriptor,
        TCriPodSpecPtr podSpec,
        TDuration pollPeriod = TDuration::MilliSeconds(100))
        : TProcessBase(path)
        , Executor_(std::move(executor))
        , ContainerSpec_(std::move(containerSpec))
        , PodDescriptor_(std::move(podDescriptor))
        , PodSpec_(std::move(podSpec))
        , PollPeriod_(pollPeriod)
    {
        // Just for symmetry with sibling classes.
        AddArgument(Path_);
    }

    void Kill(int /*signal*/) override
    {
        if (Finished_) {
            return;
        }
        Finished_ = true;

        if (!Started_) {
            THROW_ERROR_EXCEPTION("Process is not started yet");
        }

        YT_TLOG_DEBUG("Killing process");
        WaitFor(Executor_->StopContainer(ContainerDescriptor_))
            .ThrowOnError();
    }

    NNet::IConnectionWriterPtr GetStdInWriter() override
    {
        THROW_ERROR_EXCEPTION("Not implemented for CRI process");
    }

    NNet::IConnectionReaderPtr GetStdOutReader() override
    {
        THROW_ERROR_EXCEPTION("Not implemented for CRI process");
    }

    NNet::IConnectionReaderPtr GetStdErrReader() override
    {
        THROW_ERROR_EXCEPTION("Not implemented for CRI process");
    }

private:
    const ICriExecutorPtr Executor_;
    const TCriContainerSpecPtr ContainerSpec_;
    const TCriPodDescriptorPtr PodDescriptor_;
    const TCriPodSpecPtr PodSpec_;
    const TDuration PollPeriod_;

    NLogging::TLogger Logger = NCri::Logger();

    TCriDescriptor ContainerDescriptor_;

    TPeriodicExecutorPtr AsyncWaitExecutor_;

    void DoSpawn() override
    {
        if (ContainerSpec_->Command.empty()) {
            // TODO(dgolear): Switch to std::string.
            ContainerSpec_->Command = {TString(Path_)};
        }
        ContainerSpec_->Arguments = std::vector<std::string>(Args_.begin() + 1, Args_.end());
        ContainerSpec_->WorkingDirectory = WorkingDirectory_;

        for (const auto& keyVal : Env_) {
            TStringBuf key, val;
            if (TStringBuf(keyVal).TrySplit('=', key, val)) {
                ContainerSpec_->Environment[std::string(key)] = val;
            }
        }

        Logger.AddTag("Pod", *PodDescriptor_);

        YT_TLOG_DEBUG("Creating container")
            .With("Container", ContainerSpec_->Name);

        ContainerDescriptor_ = WaitFor(Executor_->CreateContainer(ContainerSpec_, PodDescriptor_, PodSpec_))
            .ValueOrThrow();

        Logger.AddTag("Container", ContainerDescriptor_);

        YT_TLOG_DEBUG("Spawning process")
            .With("Command", ContainerSpec_->Command[0])
            .With("Environment", ContainerSpec_->Environment);

        YT_VERIFY(!Started_);
        Started_ = true;

        if (Finished_) {
            THROW_ERROR_EXCEPTION("Process is already killed");
        }

        WaitFor(Executor_->StartContainer(ContainerDescriptor_))
            .ThrowOnError();

        // TODO(khkebnikov) replace polling with CRI event
        AsyncWaitExecutor_ = New<TPeriodicExecutor>(
            GetSyncInvoker(),
            BIND(&TCriProcess::PollContainerStatus, MakeStrong(this)),
            PollPeriod_);

        AsyncWaitExecutor_->Start();
    }

    void PollContainerStatus()
    {
        Executor_->GetContainerStatus(ContainerDescriptor_)
            .AsUnique().Subscribe(BIND(&TCriProcess::OnContainerStatus, MakeStrong(this)));
    }

    void OnContainerStatus(TErrorOr<TCriRuntimeApi::TRspContainerStatusPtr>&& responseOrError)
    {
        if (!responseOrError.IsOK()) {
            // TODO(khlebnikov): Handle NotFound as abort, but gRPC code is not mapped yet.
            // TODO(khlebnikov): Maybe add common EProcessErrorCode::Lost.
            static constexpr auto Message = "Cannot get container status"_sb;
            auto error = TError(Message)
                .With("container_name", ContainerDescriptor_.Name)
                .With("container_id", ContainerDescriptor_.Id)
                .With("pod_name", PodDescriptor_->Name)
                .With("pod_id", PodDescriptor_->Id)
                .With(responseOrError);
            YT_TLOG_ERROR(Message)
                .With(responseOrError);
            YT_UNUSED_FUTURE(AsyncWaitExecutor_->Stop());
            FinishedPromise_.TrySet(std::move(error));
            return;
        }
        auto& response = responseOrError.Value();
        if (!response->has_status()) {
            return;
        }
        auto status = response->status();
        if (status.state() == NProto::CONTAINER_EXITED) {
            auto error = DecodeExitCode(status.exit_code(), status.reason());
            YT_TLOG_DEBUG("Process finished")
                .With(error);
            YT_UNUSED_FUTURE(AsyncWaitExecutor_->Stop());
            FinishedPromise_.TrySet(error);
        }
    }

    void CleanUpParent() override
    { }
};

DEFINE_REFCOUNTED_TYPE(TCriProcess)

////////////////////////////////////////////////////////////////////////////////

class TCriExecutor
    : public ICriExecutor
{
public:
    TCriExecutor(
        TCriExecutorConfigPtr config,
        IChannelFactoryPtr channelFactory)
        : Config_(std::move(config))
        , RuntimeApi_(CreateRetryingChannel(Config_, channelFactory->CreateChannel(Config_->RuntimeEndpoint), GetRetryChecker()))
        , ImageApi_(CreateRetryingChannel(Config_, channelFactory->CreateChannel(Config_->ImageEndpoint), GetRetryChecker()))
        , Attempt_(RandomNumber<ui32>())
    { }

    std::string GetPodCgroup(std::string podName) const override
    {
        TStringBuilder cgroup;
        cgroup.AppendString(Config_->BaseCgroup);
        cgroup.AppendString("/");

        if (Config_->BaseCgroup.ends_with(SystemdSliceSuffix)) {
            auto sliceName = podName;

            // Build name of nested slice in systemd notaion, see manpage systemd.slice.
            SubstGlobal(sliceName, "-", "_");
            auto parentSlice = NFS::GetFileNameWithoutExtension(Config_->BaseCgroup);
            if (parentSlice != "-") {
                sliceName = Format("%v-%v", parentSlice, sliceName);
            }

            cgroup.AppendString(sliceName);
            cgroup.AppendString(SystemdSliceSuffix);
        } else {
            cgroup.AppendString(podName);
        }

        return cgroup.Flush();
    }

    TFuture<TCriRuntimeApi::TRspStatusPtr> GetRuntimeStatus(bool verbose = false) override
    {
        auto req = RuntimeApi_.Status();
        req->set_verbose(verbose);
        return req->Invoke();
    }

    TFuture<TCriRuntimeApi::TRspListPodSandboxPtr> ListPodSandbox(
        std::function<void(NProto::PodSandboxFilter&)> initFilter = nullptr) override
    {
        auto req = RuntimeApi_.ListPodSandbox();

        {
            auto* filter = req->mutable_filter();

            if (const auto& namespace_ = Config_->Namespace; !namespace_.empty()) {
                auto& labels = *filter->mutable_label_selector();
                labels[YTPodNamespaceLabel] = namespace_;
            }

            if (initFilter) {
                initFilter(*filter);
            }
        }

        return req->Invoke();
    }

    TFuture<TCriRuntimeApi::TRspListContainersPtr> ListContainers(
        std::function<void(NProto::ContainerFilter&)> initFilter = nullptr) override
    {
        auto req = RuntimeApi_.ListContainers();

        {
            auto* filter = req->mutable_filter();

            if (const auto& namespace_ = Config_->Namespace; !namespace_.empty()) {
                auto& labels = *filter->mutable_label_selector();
                labels[YTPodNamespaceLabel] = namespace_;
            }

            if (initFilter) {
                initFilter(*filter);
            }
        }

        return req->Invoke();
    }

    TFuture<void> ForEachPodSandbox(
        const TCallback<void(TCriPodDescriptorPtr, const NProto::PodSandbox&)>& callback,
        std::function<void(NProto::PodSandboxFilter&)> initFilter) override
    {
        return ListPodSandbox(initFilter).Apply(BIND([=] (const TCriRuntimeApi::TRspListPodSandboxPtr& rsp) {
            for (const auto& pod : rsp->items()) {
                callback(TCriPodDescriptor::Create(pod.metadata().name(), pod.id()), pod);
            }
        }));
    }

    TFuture<void> ForEachContainer(
        const TCallback<void(const TCriDescriptor&, const NProto::Container&)>& callback,
        std::function<void(NProto::ContainerFilter&)> initFilter = nullptr) override
    {
        return ListContainers(initFilter).Apply(BIND([=] (const TCriRuntimeApi::TRspListContainersPtr& rsp) {
            for (const auto& container : rsp->containers()) {
                TCriDescriptor descriptor{.Name = container.metadata().name(), .Id = container.id()};
                callback(descriptor, container);
            }
        }));
    }

    TFuture<TCriRuntimeApi::TRspPodSandboxStatusPtr> GetPodSandboxStatus(
        const TCriPodDescriptorPtr& podDescriptor, bool verbose = false) override
    {
        auto req = RuntimeApi_.PodSandboxStatus();
        req->set_pod_sandbox_id(podDescriptor->Id);
        req->set_verbose(verbose);
        return req->Invoke();
    }

    TFuture<TCriRuntimeApi::TRspContainerStatusPtr> GetContainerStatus(
        const TCriDescriptor& descriptor, bool verbose = false) override
    {
        auto req = RuntimeApi_.ContainerStatus();
        req->set_container_id(descriptor.Id);
        req->set_verbose(verbose);
        return req->Invoke();
    }

    TFuture<TCriPodDescriptorPtr> RunPodSandbox(TCriPodSpecPtr podSpec) override
    {
        auto req = RuntimeApi_.RunPodSandbox();

        FillPodSandboxConfig(req->mutable_config(), *podSpec);

        if (!Config_->RuntimeHandler.empty()) {
            req->set_runtime_handler(Config_->RuntimeHandler);
        }

        return req->Invoke().Apply(BIND([name = podSpec->Name] (const TCriRuntimeApi::TRspRunPodSandboxPtr& rsp) -> TCriPodDescriptorPtr {
            return TCriPodDescriptor::Create(name, rsp->pod_sandbox_id());
        }));
    }

    TFuture<void> StopPodSandbox(const TCriPodDescriptorPtr& podDescriptor) override
    {
        auto req = RuntimeApi_.StopPodSandbox();
        req->set_pod_sandbox_id(podDescriptor->Id);
        return req->Invoke().AsVoid();
    }

    TFuture<void> RemovePodSandbox(const TCriPodDescriptorPtr& podDescriptor) override
    {
        auto req = RuntimeApi_.RemovePodSandbox();
        req->set_pod_sandbox_id(podDescriptor->Id);
        return req->Invoke().AsVoid();
    }

    TFuture<void> UpdatePodResources(
        const TCriPodDescriptorPtr& /*pod*/,
        const TCriContainerResources& /*resources*/) override
    {
        return MakeFuture(TError("Not implemented"));
    }

    TFuture<TCriDescriptor> CreateContainer(
        TCriContainerSpecPtr containerSpec,
        const TCriPodDescriptorPtr& podDescriptor,
        TCriPodSpecPtr podSpec) override
    {
        auto req = RuntimeApi_.CreateContainer();
        req->set_pod_sandbox_id(podDescriptor->Id);

        auto* config = req->mutable_config();

        {
            auto* metadata = config->mutable_metadata();
            metadata->set_name(containerSpec->Name);

            // Set unique attempt for each newly created container.
            metadata->set_attempt(Attempt_++);
        }

        {
            auto& labels = *config->mutable_labels();

            for (const auto& [key, val] : containerSpec->Labels) {
                labels[key] = val;
            }

            labels[YTPodNamespaceLabel] = Config_->Namespace;
            labels[YTPodNameLabel] = podSpec->Name;
            labels[YTContainerNameLabel] = containerSpec->Name;
        }

        FillImageSpec(config->mutable_image(), containerSpec->Image);

        for (const auto& mountSpec : containerSpec->BindMounts) {
            auto* mount = config->add_mounts();
            mount->set_container_path(mountSpec.ContainerPath);
            mount->set_host_path(mountSpec.HostPath);
            mount->set_readonly(mountSpec.ReadOnly);
            mount->set_propagation(NProto::PROPAGATION_PRIVATE);
        }

        for (const auto& deviceSpec : containerSpec->BindDevices) {
            auto* device = config->add_devices();
            device->set_container_path(deviceSpec.ContainerPath);
            device->set_host_path(deviceSpec.HostPath);

            std::string permissions;
            if (Any(deviceSpec.Permissions & ECriBindDevicePermissions::Read)) {
                permissions += "r";
            }
            if (Any(deviceSpec.Permissions & ECriBindDevicePermissions::Write)) {
                permissions += "w";
            }
            if (Any(deviceSpec.Permissions & ECriBindDevicePermissions::Create)) {
                permissions += "m";
            }
            device->set_permissions(permissions);
        }

        {
            ToProto(config->mutable_command(), containerSpec->Command);
            ToProto(config->mutable_args(), containerSpec->Arguments);

            config->set_working_dir(containerSpec->WorkingDirectory);

            for (const auto& [key, val] : containerSpec->Environment) {
                auto* env = config->add_envs();
                env->set_key(key);
                env->set_value(val);
            }
        }

        {
            auto* linux = config->mutable_linux();
            FillLinuxContainerResources(linux->mutable_resources(), containerSpec->Resources);

            auto* security = linux->mutable_security_context();

            auto* namespaces = security->mutable_namespace_options();
            namespaces->set_network(NProto::NODE);

            security->set_readonly_rootfs(containerSpec->ReadOnlyRootFS);

            if (containerSpec->Credentials.Uid) {
                security->mutable_run_as_user()->set_value(*containerSpec->Credentials.Uid);
            }
            if (containerSpec->Credentials.Gid) {
                security->mutable_run_as_group()->set_value(*containerSpec->Credentials.Gid);
            }
            ToProto(security->mutable_supplemental_groups(), containerSpec->Credentials.Groups);

            auto* capabilities = security->mutable_capabilities();
            for (const auto& capability : containerSpec->CapabilitiesToAdd) {
                capabilities->add_add_capabilities(capability);
            }
        }

        FillPodSandboxConfig(req->mutable_sandbox_config(), *podSpec);

        return req->Invoke()
            .Apply(BIND([name = containerSpec->Name] (const TCriRuntimeApi::TRspCreateContainerPtr& rsp) -> TCriDescriptor {
                return TCriDescriptor{.Name = name, .Id = rsp->container_id()};
            }))
            .ToUncancelable();
    }

    TFuture<void> StartContainer(const TCriDescriptor& descriptor) override
    {
        auto req = RuntimeApi_.StartContainer();
        req->set_container_id(descriptor.Id);
        return req->Invoke().AsVoid();
    }

    TFuture<void> StopContainer(const TCriDescriptor& descriptor, TDuration timeout) override
    {
        auto req = RuntimeApi_.StopContainer();
        req->set_container_id(descriptor.Id);
        req->set_timeout(timeout.Seconds());
        return req->Invoke().AsVoid();
    }

    TFuture<void> RemoveContainer(const TCriDescriptor& descriptor) override
    {
        auto req = RuntimeApi_.RemoveContainer();
        req->set_container_id(descriptor.Id);
        return req->Invoke().AsVoid();
    }

    TFuture<void> UpdateContainerResources(const TCriDescriptor& descriptor, const TCriContainerResources& resources) override
    {
        auto req = RuntimeApi_.UpdateContainerResources();
        req->set_container_id(descriptor.Id);
        FillLinuxContainerResources(req->mutable_linux(), resources);
        return req->Invoke().AsVoid();
    }

    void CleanNamespace() override
    {
        YT_VERIFY(!Config_->Namespace.empty());
        auto pods = WaitFor(ListPodSandbox())
            .ValueOrThrow();

        {
            std::vector<TFuture<void>> futures;
            futures.reserve(pods->items_size());
            for (const auto& pod : pods->items()) {
                auto podDescriptor = TCriPodDescriptor::Create(pod.metadata().name(), pod.id());
                futures.push_back(StopPodSandbox(podDescriptor));
            }
            WaitFor(AllSucceeded(std::move(futures)))
                .ThrowOnError();
        }

        {
            std::vector<TFuture<void>> futures;
            futures.reserve(pods->items_size());
            for (const auto& pod : pods->items()) {
                auto podDescriptor = TCriPodDescriptor::Create(pod.metadata().name(), pod.id());
                futures.push_back(RemovePodSandbox(podDescriptor));
            }
            WaitFor(AllSucceeded(std::move(futures)))
                .ThrowOnError();
        }
    }

    void CleanPodSandbox(const TCriPodDescriptorPtr& podDescriptor) override
    {
        std::vector<TCriDescriptor> initialContainers;
        {
            auto listedContainers = WaitFor(ListContainers([=] (NProto::ContainerFilter& filter) {
                    filter.set_pod_sandbox_id(podDescriptor->Id);
                }))
                .ValueOrThrow();
            initialContainers.reserve(listedContainers->containers_size());
            for (const auto& container : listedContainers->containers()) {
                initialContainers.push_back(TCriDescriptor{
                    .Name = container.metadata().name(),
                    .Id = container.id(),
                });
            }
        }

        auto withRetries = [&] (
            std::vector<TCriDescriptor> containers,
            auto&& action)
        {
            auto backoffStrategy = TBackoffStrategy(Config_->RetryBackoff);
            auto deadline = Config_->RetryTimeout
                ? TInstant::Now() + *Config_->RetryTimeout
                : TInstant::Max();

            int attempt = 0;
            while (!containers.empty()) {
                ++attempt;

                std::optional<TError> firstError;
                std::tie(containers, firstError) = action(std::move(containers));
                if (containers.empty()) {
                    break;
                }

                auto retryAttemptsExhausted = false;
                auto backoffTime = TDuration::Zero();
                if (Config_->EnableExponentialRetryBackoffs) {
                    retryAttemptsExhausted = !backoffStrategy.Next();
                    backoffTime = backoffStrategy.GetBackoff();
                } else {
                    retryAttemptsExhausted = attempt >= Config_->RetryAttempts;
                    backoffTime = Config_->RetryBackoffTime;
                }

                if (retryAttemptsExhausted || TInstant::Now() + backoffTime > deadline) {
                    firstError->ThrowOnError();
                }

                YT_TLOG_WARNING("Failed to remove containers from pod sandbox; retrying stop and remove")
                    .With("Pod", *podDescriptor)
                    .With("RemainingContainerCount", containers.size())
                    .With("Attempt", attempt)
                    .With("BackoffTime", backoffTime)
                    .With("FirstError", *firstError);

                if (backoffTime > TDuration::Zero()) {
                    TDelayedExecutor::WaitForDuration(backoffTime);
                }
            }
        };

        withRetries(std::move(initialContainers), [&] (std::vector<TCriDescriptor>&& containers) {
            std::vector<TFuture<void>> removals;
            removals.reserve(containers.size());
            for (const auto& container : containers) {
                removals.push_back(StopContainer(container, TDuration::Zero())
                    .Apply(BIND(&TCriExecutor::RemoveContainer, MakeStrong(this), container)));
            }
            auto removalResults = WaitFor(AllSet(std::move(removals)))
                .ValueOrThrow();

            size_t aliveCount = 0;
            std::optional<TError> firstError;
            for (size_t index = 0; index < containers.size(); ++index) {
                const auto& res = removalResults[index];
                if (res.IsOK()) {
                    continue;
                }
                if (IsContainerNotStoppedError(res)) {
                    if (aliveCount != index) {
                        containers[aliveCount] = std::move(containers[index]);
                    }
                    ++aliveCount;
                    if (!firstError) {
                        firstError = res;
                    }
                    continue;
                }
                res.ThrowOnError();
            }
            containers.resize(aliveCount);

            return std::pair(std::move(containers), std::move(firstError));
        });
    }

    TFuture<TCriImageApi::TRspListImagesPtr> ListImages(
        std::function<void(NProto::ImageFilter&)> initFilter = nullptr) override
    {
        auto req = ImageApi_.ListImages();
        if (initFilter) {
            initFilter(*req->mutable_filter());
        }
        return req->Invoke();
    }

    TFuture<TCriImageApi::TRspImageStatusPtr> GetImageStatus(
        const TCriImageDescriptor& image,
        bool verbose = false) override
    {
        auto req = ImageApi_.ImageStatus();
        FillImageSpec(req->mutable_image(), image);
        req->set_verbose(verbose);
        return req->Invoke();
    }

    TFuture<TCriImageApi::TRspPullImagePtr> PullImage(
        const TCriImageDescriptor& image,
        TCriAuthConfigPtr authConfig = nullptr,
        TCriPodSpecPtr podSpec = nullptr) override
    {
        auto req = ImageApi_.PullImage();
        FillImageSpec(req->mutable_image(), image);
        if (authConfig) {
            FillAuthConfig(req->mutable_auth(), *authConfig);
        }
        if (podSpec) {
            FillPodSandboxConfig(req->mutable_sandbox_config(), *podSpec);
        }
        return req->Invoke();
    }

    TFuture<void> RemoveImage(const TCriImageDescriptor& image) override
    {
        auto req = ImageApi_.RemoveImage();
        FillImageSpec(req->mutable_image(), image);
        return req->Invoke().AsVoid();
    }

    TProcessBasePtr CreateProcess(
        const std::string& path,
        TCriContainerSpecPtr containerSpec,
        TCriPodDescriptorPtr podDescriptor,
        TCriPodSpecPtr podSpec) override
    {
        return New<TCriProcess>(path, this, std::move(containerSpec), std::move(podDescriptor), std::move(podSpec));
    }

private:
    const TCriExecutorConfigPtr Config_;
    TCriRuntimeApi RuntimeApi_;
    TCriImageApi ImageApi_;

    std::atomic<ui32> Attempt_;

    void FillLinuxContainerResources(NProto::LinuxContainerResources* resources, const TCriContainerResources& spec)
    {
        auto* unified = resources->mutable_unified();

        if (spec.CpuLimit) {
            i64 period = Config_->CpuPeriod.MicroSeconds();
            i64 quota = period * *spec.CpuLimit;

            resources->set_cpu_period(period);
            resources->set_cpu_quota(quota);
        }

        if (spec.MemoryLimit) {
            resources->set_memory_limit_in_bytes(*spec.MemoryLimit);
        }

        if (spec.MemoryRequest) {
            (*unified)["memory.low"] = ToString(*spec.MemoryRequest);
        }

        if (spec.MemoryOomGroup.value_or(Config_->MemoryOomGroup)) {
            (*unified)["memory.oom.group"] = "1";
        }

        if (const auto& cpusetCpus = spec.CpusetCpus) {
            resources->set_cpuset_cpus(*cpusetCpus);
        }
    }

    void FillPodSandboxConfig(NProto::PodSandboxConfig* config, const TCriPodSpec& spec)
    {
        {
            auto* metadata = config->mutable_metadata();
            metadata->set_namespace_(Config_->Namespace);
            metadata->set_name(spec.Name);
            metadata->set_uid(spec.Name);
        }

        {
            auto& labels = *config->mutable_labels();
            labels[YTPodNamespaceLabel] = Config_->Namespace;
            labels[YTPodNameLabel] = spec.Name;
        }

        {
            auto* linux = config->mutable_linux();
            linux->set_cgroup_parent(GetPodCgroup(spec.Name));

            auto* security = linux->mutable_security_context();
            auto* namespaces = security->mutable_namespace_options();
            namespaces->set_network(NProto::NODE);
        }
    }

    void FillImageSpec(NProto::ImageSpec* spec, const TCriImageDescriptor& image)
    {
        spec->set_image(image.Id.empty() ? image.Image : image.Id);
        spec->set_user_specified_image(image.Image);
    }

    void FillAuthConfig(NProto::AuthConfig* auth, const TCriAuthConfig& authConfig)
    {
        if (!authConfig.Username.empty()) {
            auth->set_username(authConfig.Username);
        }
        if (!authConfig.Password.empty()) {
            auth->set_password(authConfig.Password);
        }
        if (!authConfig.Auth.empty()) {
            auth->set_auth(authConfig.Auth);
        }
        if (!authConfig.ServerAddress.empty()) {
            auth->set_server_address(authConfig.ServerAddress);
        }
        if (!authConfig.IdentityToken.empty()) {
            auth->set_identity_token(authConfig.IdentityToken);
        }
        if (!authConfig.RegistryToken.empty()) {
            auth->set_registry_token(authConfig.RegistryToken);
        }
    }

    TRetryChecker GetRetryChecker()
    {
        return BIND_NO_PROPAGATE([config = Config_] (const TError& error) {
            if (IsRetriableError(error)) {
                return true;
            }
            if (error.GetCode() == NYT::EErrorCode::Generic) {
                const auto& message = error.GetMessage();
                for (const auto& prefix : config->RetryErrorPrefixes) {
                    if (message.starts_with(prefix)) {
                        return true;
                    }
                }
                if (config->RetryErrorPattern) {
                    return re2::RE2::PartialMatch(message, *config->RetryErrorPattern);
                }
            }
            return false;
        });
    }
};

////////////////////////////////////////////////////////////////////////////////

ICriExecutorPtr CreateCriExecutor(
    TCriExecutorConfigPtr config,
    NRpc::IChannelFactoryPtr channelFactory)
{
    return New<TCriExecutor>(
        std::move(config),
        channelFactory ? std::move(channelFactory) : GetDefaultGrpcChannelFactory());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NContainers::NCri
