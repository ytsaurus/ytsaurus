#include "batch.h"
#include "row.h"

#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/companion/server/batch_processor.h>
#include <yt/yt/flow/library/cpp/companion/server/config.h>
#include <yt/yt/flow/library/cpp/companion/server/pipeline.h>
#include <yt/yt/flow/library/cpp/companion/server/server.h>

#include <yt/yt/python/common/helpers.h>
#include <yt/yt/python/common/shutdown.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/misc/finally.h>

#include <library/cpp/yt/misc/tls.h>

#include <util/string/cast.h>
#include <util/system/env.h>

#include <CXX/Extensions.hxx>

#include <algorithm>
#include <exception>
#include <limits>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace NYT::NFlow::NPythonCompanion {
namespace {

using namespace NCompanionServer;
using namespace NPython;

////////////////////////////////////////////////////////////////////////////////

YT_DEFINE_THREAD_LOCAL(int, PythonCallbackDepth, 0);
YT_DEFINE_THREAD_LOCAL(int, NativeLifecycleDepth, 0);

class TPythonCallable
    : public TRefCounted
{
public:
    explicit TPythonCallable(PyObject* callable)
        : Callable_(callable)
    {
        if (!PyCallable_Check(Callable_)) {
            throw Py::TypeError("Expected a callable");
        }
        Py_INCREF(Callable_);
    }

    ~TPythonCallable() override
    {
        // Jobs can retire on a native thread, including during server shutdown.
        TGilGuard guard;
        ++PythonCallbackDepth();
        auto callbackGuard = Finally([] {
            --PythonCallbackDepth();
        });
        Py_DECREF(Callable_);
    }

    Py::Callable Get() const
    {
        return Py::Callable(Callable_);
    }

private:
    PyObject* const Callable_;
};

using TPythonCallablePtr = TIntrusivePtr<TPythonCallable>;

template <class F>
auto InvokePython(F&& function)
{
    TGilGuard gilGuard;
    ++PythonCallbackDepth();
    auto callbackGuard = Finally([] {
        --PythonCallbackDepth();
    });

    // Python may block and release the GIL, but this scope must not switch fibers.
    try {
        return function();
    } catch (const Py::BaseException&) {
        THROW_ERROR_EXCEPTION("Python companion callback failed")
            .With(Py::BuildErrorFromPythonException(/*clear*/ true));
    }
}

TJobBatchProcessorFactory MakeFactory(TPythonCallablePtr factory, THashSet<TStreamId> customStreams)
{
    return BIND([factory = std::move(factory), customStreams = std::move(customStreams)] (
        const TJobId& jobId,
        const TComputationId& computationId,
        const NProto::NCompanion::TJobInfo& jobInfo) -> TJobBatchProcessor {
        auto serialized = jobInfo.SerializeAsString();
        auto processor = InvokePython([&] {
            auto callback = factory->Get().apply(Py::TupleN(
                Py::String(std::string(computationId.Underlying())),
                Py::String(ToString(jobId.Underlying())),
                Py::Bytes(serialized.data(), serialized.size())));
            return New<TPythonCallable>(callback.ptr());
        });

        return BIND([processor = std::move(processor), customStreams] (
            const TJobBatchInput& input,
            TJobBatchOutput* output) {
            auto batch = DecodeBatch(input, customStreams);
            InvokePython([&] {
                auto result = processor->Get().apply(Py::TupleN(WrapBatch(batch)));
                UnwrapBatch(result, customStreams, output);
            });

            for (auto& group : output->Groups) {
                for (auto& message : group.Messages) {
                    message.MessageId = TMessageId("1");
                    message.PayloadSchema = input.StreamSpecs->GetSchema(message.StreamId);
                }
            }
        });
    });
}

////////////////////////////////////////////////////////////////////////////////

using TComputationTypes = THashMap<TComputationId, ECompanionComputationType>;

class TServerState
    : public TRefCounted
{
public:
    TServerState(
        std::optional<int> port,
        TComputationTypes computations,
        TJobBatchProcessorFactory factory,
        std::optional<int> processingThreadCount)
        : Port_(port)
        , Computations_(std::move(computations))
        , Factory_(std::move(factory))
        , ProcessingThreadCount_(processingThreadCount)
    { }

    void Start()
    {
        auto guard = std::lock_guard(Lock_);
        THROW_ERROR_EXCEPTION_UNLESS(!Finalized_, "Native companion has been finalized");
        if (Server_) {
            return;
        }

        TPipeline pipeline;
        for (const auto& [id, type] : Computations_) {
            pipeline.AddBatchProcessor(id, type, Factory_);
        }
        const bool embedded = Port_ && GetEnv("YT_FLOW_COMPANION_CONFIG").empty() && GetEnv("YT_FLOW_MODE").empty();
        auto config = embedded
            ? New<NCompanion::TCompanionExecutionConfig>()
            : LoadCompanionExecutionConfigFromEnv();
        if (Port_) {
            config->Transport = NCompanion::ECompanionTransport::YTRpc;
            config->UnixDomainSocketPath.reset();
            config->Port = *Port_;
        }
        if (ProcessingThreadCount_) {
            config->ProcessingThreadCount = ProcessingThreadCount_;
        }
        auto server = New<TCompanionServer>(std::move(config), std::move(pipeline));
        try {
            server->Start();
        } catch (...) {
            auto error = std::current_exception();
            try {
                server->Stop();
            } catch (...) {
                // Preserve the startup error after best-effort cleanup.
            }
            std::rethrow_exception(error);
        }
        Server_ = std::move(server);
    }

    void Stop()
    {
        auto guard = std::lock_guard(Lock_);
        StopLocked();
    }

    int GetProcessingThreadCount()
    {
        auto guard = std::lock_guard(Lock_);
        THROW_ERROR_EXCEPTION_UNLESS(Server_, "Native companion server is not running");
        return Server_->GetProcessingThreadCount();
    }

    void Finalize()
    {
        TJobBatchProcessorFactory factory;
        {
            auto guard = std::lock_guard(Lock_);
            auto cleanupGuard = Finally([&] {
                Finalized_ = true;
                factory = std::move(Factory_);
            });
            StopLocked();
        }
        // DECREF can destroy a Server captured by the Python factory.
        factory = {};
    }

private:
    const std::optional<int> Port_;
    const TComputationTypes Computations_;
    TJobBatchProcessorFactory Factory_;
    const std::optional<int> ProcessingThreadCount_;
    TCompanionServerPtr Server_;
    std::mutex Lock_;
    bool Finalized_ = false;

    void StopLocked()
    {
        if (auto server = std::exchange(Server_, nullptr)) {
            server->Stop();
        }
    }
};

using TServerStatePtr = TIntrusivePtr<TServerState>;

// Accessed under the GIL; atexit drains native jobs before Python finalization.
std::vector<TServerStatePtr> LiveServers;
bool ShuttingDown = false;

void ValidateLifecycleThread()
{
    if (PythonCallbackDepth() > 0 || NativeLifecycleDepth() > 0) {
        throw Py::RuntimeError("Cannot start or stop a native companion from its Python callback or finalizer");
    }
}

template <class F>
void InvokeLifecycle(F&& function)
{
    ++NativeLifecycleDepth();
    auto depthGuard = Finally([] {
        --NativeLifecycleDepth();
    });
    TReleaseAcquireGilGuard gilGuard;
    function();
}

void FinalizeState(const TServerStatePtr& state)
{
    InvokeLifecycle([&] {
        state->Finalize();
    });
}

void ReportDestructorError(const std::exception& error)
{
    PyObject* type = nullptr;
    PyObject* value = nullptr;
    PyObject* traceback = nullptr;
    PyErr_Fetch(&type, &value, &traceback);
    PyErr_SetString(PyExc_RuntimeError, error.what());
    PyErr_WriteUnraisable(Py_None);
    PyErr_Restore(type, value, traceback);
}

////////////////////////////////////////////////////////////////////////////////

class TServer
    : public Py::PythonClass<TServer>
{
public:
    TServer(Py::PythonClassInstance* self, Py::Tuple& args, Py::Dict& kwargs)
        : Py::PythonClass<TServer>(self, args, kwargs)
    {
        if (ShuttingDown) {
            throw Py::RuntimeError("Python companion runtime is shutting down");
        }
        std::optional<int> port;
        auto portArg = ExtractArgument(args, kwargs, "port");
        if (!portArg.isNone()) {
            auto value = Py::ConvertToLongLong(portArg);
            if (value <= 0 || value >= 65536) {
                throw Py::ValueError("Port must be in [1, 65535]");
            }
            port = static_cast<int>(value);
        }
        auto computationTypes = Py::Dict(ExtractArgument(args, kwargs, "computation_types"));
        auto factory = ExtractArgument(args, kwargs, "factory");
        std::optional<int> processingThreadCount;
        if (HasArgument(args, kwargs, "processing_thread_count")) {
            auto value = ExtractArgument(args, kwargs, "processing_thread_count");
            if (!value.isNone()) {
                if (!PyLong_Check(value.ptr()) || PyBool_Check(value.ptr())) {
                    throw Py::TypeError("processing_thread_count must be an integer");
                }
                int overflow = 0;
                auto count = PyLong_AsLongLongAndOverflow(value.ptr(), &overflow);
                if (PyErr_Occurred()) {
                    throw Py::Exception();
                }
                if (overflow || count <= 0 || count > std::numeric_limits<int>::max()) {
                    throw Py::ValueError("processing_thread_count must be in [1, INT_MAX]");
                }
                processingThreadCount = static_cast<int>(count);
            }
        }
        THashSet<TStreamId> customStreams;
        if (HasArgument(args, kwargs, "custom_streams")) {
            for (const auto& stream : Py::List(ExtractArgument(args, kwargs, "custom_streams"))) {
                customStreams.emplace(Py::ConvertStringObjectToString(stream));
            }
        }
        ValidateArgumentsEmpty(args, kwargs);

        TComputationTypes computations;
        for (const auto& key : computationTypes.keys()) {
            auto id = Py::ConvertStringObjectToString(key);
            auto type = Py::ConvertStringObjectToString(computationTypes.getItem(key));
            if (type != "transform" && type != "source") {
                throw Py::ValueError("Computation type must be 'transform' or 'source'");
            }
            computations.emplace(TComputationId(id), type == "source" ? ECompanionComputationType::Source : ECompanionComputationType::Transform);
        }

        State_ = New<TServerState>(
            port,
            std::move(computations),
            MakeFactory(New<TPythonCallable>(factory.ptr()), std::move(customStreams)),
            processingThreadCount);
        LiveServers.push_back(State_);
    }

    ~TServer() override
    {
        if (!State_ || PythonCallbackDepth() > 0 || NativeLifecycleDepth() > 0) {
            // The registry retains servers released by callbacks or native teardown.
            return;
        }
        try {
            FinalizeState(State_);
        } catch (const std::exception& error) {
            ReportDestructorError(error);
        }
        std::erase(LiveServers, State_);
    }

    Py::Object CheckLifecycleThread()
    {
        ValidateLifecycleThread();
        return Py::None();
    }
    PYCXX_NOARGS_METHOD_DECL(TServer, CheckLifecycleThread)

    Py::Object Start()
    {
        ValidateLifecycleThread();
        try {
            InvokeLifecycle([&] {
                State_->Start();
            });
        } catch (const std::exception& error) {
            throw Py::RuntimeError(error.what());
        }
        return Py::None();
    }
    PYCXX_NOARGS_METHOD_DECL(TServer, Start)

    Py::Object Stop()
    {
        ValidateLifecycleThread();
        try {
            InvokeLifecycle([&] {
                State_->Stop();
            });
        } catch (const std::exception& error) {
            throw Py::RuntimeError(error.what());
        }
        return Py::None();
    }
    PYCXX_NOARGS_METHOD_DECL(TServer, Stop)

    Py::Object GetProcessingThreadCount()
    {
        ValidateLifecycleThread();
        int count = 0;
        try {
            InvokeLifecycle([&] {
                count = State_->GetProcessingThreadCount();
            });
        } catch (const std::exception& error) {
            throw Py::RuntimeError(error.what());
        }
        return Py::Long(count);
    }
    PYCXX_NOARGS_METHOD_DECL(TServer, GetProcessingThreadCount)

    static void InitType()
    {
        behaviors().name("_flow_companion_native.Server");
        behaviors().doc("C++ companion host. Close with stop() before interpreter shutdown.");
        behaviors().supportGetattro();
        behaviors().supportSetattro();
        PYCXX_ADD_NOARGS_METHOD(_validate_lifecycle_thread, CheckLifecycleThread, "Reject reentrant lifecycle calls.");
        PYCXX_ADD_NOARGS_METHOD(start, Start, "Starts the native companion server.");
        PYCXX_ADD_NOARGS_METHOD(stop, Stop, "Stops the native companion server and joins its threads.");
        PYCXX_ADD_NOARGS_METHOD(get_processing_thread_count, GetProcessingThreadCount, "Returns the applied native processing pool size.");
        behaviors().readyType();
    }

private:
    TServerStatePtr State_;
};

////////////////////////////////////////////////////////////////////////////////

class TModule
    : public Py::ExtensionModule<TModule>
{
public:
    TModule()
        : Py::ExtensionModule<TModule>("_flow_companion_native")
    {
        TServer::InitType();
        add_keyword_method("_shutdown", &TModule::Shutdown, "Finalizes native companion servers.");
        initialize("Python bindings for the C++ Flow companion host.");
        InitRowTypes(moduleDictionary());
        InitOutputType(moduleDictionary());
        moduleDictionary().setItem("Server", TServer::type());

        RegisterShutdown();
        auto atexit = Py::Module(PyImport_ImportModule("atexit"), /*owned*/ true);
        Py::Callable(atexit.getAttr("register")).apply(Py::TupleN(moduleDictionary().getItem("_shutdown")));
    }

    Py::Object Shutdown(const Py::Tuple&, const Py::Dict&)
    {
        ValidateLifecycleThread();
        ShuttingDown = true;
        auto servers = std::exchange(LiveServers, {});
        for (const auto& server : servers) {
            try {
                FinalizeState(server);
            } catch (const std::exception& error) {
                ReportDestructorError(error);
            }
        }
        return Py::None();
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NPythonCompanion

extern "C" PyObject* PyInit__flow_companion_native()
{
    static auto* module = new NYT::NFlow::NPythonCompanion::TModule;
    return module->module().ptr();
}
