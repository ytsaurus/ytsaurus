#include "rpc.h"

#include <yt/yt/python/common/helpers.h>
#include <yt/yt/python/common/shutdown.h>

#include <CXX/Extensions.hxx>

#include <exception>
#include <optional>

namespace NYT::NFlow::NPythonCompanion {
namespace {

using namespace NPython;

////////////////////////////////////////////////////////////////////////////////

class TClient
    : public Py::PythonClass<TClient>
{
public:
    TClient(Py::PythonClassInstance* self, Py::Tuple& args, Py::Dict& kwargs)
        : Py::PythonClass<TClient>(self, args, kwargs)
    {
        auto address = Py::ConvertStringObjectToString(ExtractArgument(args, kwargs, "address"));
        ValidateArgumentsEmpty(args, kwargs);
        try {
            Proxy_.emplace(NCompanion::CreateCompanionProxy(address, NCompanion::ECompanionTransport::YTRpc));
        } catch (const std::exception& error) {
            throw Py::RuntimeError(error.what());
        }
    }

    Py::Object Invoke(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto method = Py::ConvertStringObjectToString(ExtractArgument(args, kwargs, "method"));
        auto body = Py::ConvertStringObjectToString(ExtractArgument(args, kwargs, "body"));
        auto timeout = Py::ConvertToLongLong(ExtractArgument(args, kwargs, "timeout_ms"));
        ValidateArgumentsEmpty(args, kwargs);
        if (body.size() > NCompanion::MaxCompanionBatchRpcSize || timeout <= 0) {
            throw Py::ValueError("Invalid companion request size or timeout");
        }
        TProtobufString response;
        try {
            TReleaseAcquireGilGuard gilGuard;
            response = InvokeCompanion(*Proxy_, method, body, TDuration::MilliSeconds(timeout));
        } catch (const std::exception& error) {
            throw Py::RuntimeError(error.what());
        }
        return Py::Bytes(response.data(), response.size());
    }
    PYCXX_KEYWORDS_METHOD_DECL(TClient, Invoke)

    static void InitType()
    {
        behaviors().name("_flow_companion_test_client._Client");
        behaviors().supportGetattro();
        PYCXX_ADD_KEYWORDS_METHOD(invoke, Invoke, "Send a companion request over YT RPC.");
        behaviors().readyType();
    }

private:
    std::optional<NCompanion::TCompanionProxy> Proxy_;
};

////////////////////////////////////////////////////////////////////////////////

class TClientModule
    : public Py::ExtensionModule<TClientModule>
{
public:
    TClientModule()
        : Py::ExtensionModule<TClientModule>("_flow_companion_test_client")
    {
        TClient::InitType();
        initialize("Loopback YT RPC client for companion tests and benchmarks.");
        moduleDictionary().setItem("_Client", TClient::type());
        RegisterShutdown();
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NPythonCompanion

extern "C" PyObject* PyInit__flow_companion_test_client()
{
    static auto* module = new NYT::NFlow::NPythonCompanion::TClientModule;
    return module->module().ptr();
}
