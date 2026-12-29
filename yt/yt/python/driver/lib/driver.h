#pragma once

#include <yt/yt/python/common/helpers.h>

#include <yt/yt/client/api/config.h>

#include <yt/yt/client/driver/driver.h>

namespace NYT::NPython {

////////////////////////////////////////////////////////////////////////////////

//! Returns true if the current process is a fork of a process that had created a driver.
//! See https://ytsaurus.tech/docs/api/python/userdoc#threadsafety.
bool HasForkOccurredAfterDriverCreation();

//! Throws a Python exception if HasForkOccurredAfterDriverCreation() is true.
void ValidateNoForkOccurred();

////////////////////////////////////////////////////////////////////////////////

#define PYCXX_DECLARE_DRIVER_METHODS(className) \
    PYCXX_KEYWORDS_METHOD_DECL(className, Execute) \
    PYCXX_KEYWORDS_METHOD_DECL(className, RegisterAlienTransaction) \
    PYCXX_KEYWORDS_METHOD_DECL(className, GetCommandDescriptor) \
    PYCXX_KEYWORDS_METHOD_DECL(className, GetCommandDescriptors) \
    PYCXX_KEYWORDS_METHOD_DECL(className, Terminate) \
    PYCXX_KEYWORDS_METHOD_DECL(className, GetConfig) \
    PYCXX_VARARGS_METHOD_DECL(className, DeepCopy)

#define PYCXX_ADD_DRIVER_METHODS \
    PYCXX_ADD_KEYWORDS_METHOD( \
        execute, \
        Execute, \
        "Executes the request"); \
    PYCXX_ADD_KEYWORDS_METHOD( \
        register_alien_transaction, \
        RegisterAlienTransaction, \
        "Registers a transaction managed by another driver as alien"); \
    PYCXX_ADD_KEYWORDS_METHOD( \
        get_command_descriptor, \
        GetCommandDescriptor, \
        "Describes a given command"); \
    PYCXX_ADD_KEYWORDS_METHOD( \
        get_command_descriptors, \
        GetCommandDescriptors, \
        "Describes all commands"); \
    PYCXX_ADD_KEYWORDS_METHOD( \
        terminate, \
        Terminate, \
        "Terminate driver instance"); \
    PYCXX_ADD_KEYWORDS_METHOD( \
        get_config, \
        GetConfig, "Get config"); \
    PYCXX_ADD_VARARGS_METHOD( \
        __deepcopy__, \
        DeepCopy, \
        "Deep copy driver instance");

////////////////////////////////////////////////////////////////////////////////

class TDriverBase
{
public:
    TDriverBase();
    ~TDriverBase();

    void Initialize(
        const NDriver::IDriverPtr& driver,
        const NYTree::INodePtr& configNode);

    Py::Object Execute(Py::Tuple& args, Py::Dict& kwargs);
    Py::Object RegisterAlienTransaction(Py::Tuple& args, Py::Dict& kwargs);
    Py::Object GetCommandDescriptor(Py::Tuple& args, Py::Dict& kwargs);
    Py::Object GetCommandDescriptors(Py::Tuple& args, Py::Dict& kwargs);
    Py::Object Terminate(const Py::Tuple& args, const Py::Dict& kwargs);
    Py::Object GetConfig(const Py::Tuple& args, const Py::Dict& kwargs);
    Py::Object DeepCopy(const Py::Tuple& args);

private:
    const TGuid Id_;
    bool Terminated_ = false;
    bool Initialized_ = false;

    void DoTerminate();

protected:
    NDriver::IDriverPtr UnderlyingDriver_;
    NYTree::INodePtr ConfigNode_;

    const NLogging::TLogger Logger;

    virtual Py::Type GetDriverType() const = 0;
};

////////////////////////////////////////////////////////////////////////////////

void InitializeDriverModule();

////////////////////////////////////////////////////////////////////////////////

class TDriverModuleBase
{
public:
    using PycxxMethod = Py::Object (TDriverModuleBase::*)(const Py::Tuple &args, const Py::Dict& kwargs);

    void Initialize(
        const std::string& moduleName,
        std::function<void()> initTypeFunction,
        std::function<void()> initModule,
        std::function<Py::Dict()> getModuleDictionary,
        std::function<void(const char*, PycxxMethod, const char*)> addPycxxMethod);

    Py::Object ConfigureLogging(const Py::Tuple& args_, const Py::Dict& kwargs_);
    Py::Object ConfigureAddressResolver(const Py::Tuple& args_, const Py::Dict& kwargs_);
    Py::Object ConfigureYPServiceDiscovery(const Py::Tuple& args_, const Py::Dict& kwargs_);
    Py::Object ConfigureTracing(const Py::Tuple& args_, const Py::Dict& kwargs_);
    Py::Object ReopenLogs(const Py::Tuple& args_, const Py::Dict& kwargs_);
    Py::Object Shutdown(const Py::Tuple& args_, const Py::Dict& kwargs_);
    Py::Object InternalShutdown(const Py::Tuple& args_, const Py::Dict& kwargs_);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPython
