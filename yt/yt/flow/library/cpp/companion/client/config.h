#pragma once

#include "public.h"

#include <yt/yt/core/http/public.h>
#include <yt/yt/core/https/public.h>

#include <yt/yt/core/ypath/public.h>

#include <yt/yt/library/profiling/solomon/config.h>

#include <optional>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

//! Node exporter configuration passed to the companion.
struct TCompanionMonitoringConfig
    : public NProfiling::TSolomonExporterConfig
{
    REGISTER_YSON_STRUCT(TCompanionMonitoringConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCompanionMonitoringConfig);

////////////////////////////////////////////////////////////////////////////////

//! User-facing companion configuration (TFlowNodeConfig::Companion).
//! Contains only fields a user can set in YSON config.
struct TCompanionConfig
    : public NYTree::TYsonStruct
{
    int Port{};
    int MonitoringPort{};
    int CompanionProcessCount{};

    //! Native processing pool size; defaults to the node CPU budget or host CPU count.
    std::optional<int> ProcessingThreadCount;

    //! HTTP clients handed to the process functions hosted by a C++ companion
    //! (IRuntimeInitContext::GetHttpClient); mirror the same-named TFlowNodeConfig
    //! fields. Companions in other languages ignore them. The config travels in the
    //! companion process environment; an HTTPS private key must use "file_name".
    NHttp::TClientConfigPtr HttpClientConfig;
    NHttps::TClientConfigPtr HttpsClientConfig;
    int HttpPollerThreads{};

    REGISTER_YSON_STRUCT(TCompanionConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCompanionConfig);

////////////////////////////////////////////////////////////////////////////////

//! Wire-format config: serialized into YT_FLOW_COMPANION_CONFIG
//! and stored in the companion singleton state.
struct TCompanionExecutionConfig
    : public TCompanionConfig
{
    ECompanionTransport Transport = ECompanionTransport::Grpc;
    //! Filesystem socket selected by the worker for YT RPC.
    std::optional<std::string> UnixDomainSocketPath;
    //! PID of the worker that spawned the C++ companion.
    std::optional<int> WorkerPid;
    std::string ClusterUrl;
    NYPath::TYPath PipelinePath;
    TCompanionMonitoringConfigPtr Monitoring;
    //! CPU metadata resolved by the node that launches this companion.
    TNodeInfoPtr NodeInfo;
    //! Identifies one worker spawn of the companion; all processes of a multi-process companion share it.
    std::string SessionId;

    REGISTER_YSON_STRUCT(TCompanionExecutionConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCompanionExecutionConfig);

////////////////////////////////////////////////////////////////////////////////

//! Builds a validated run config; |solomonExporterConfig| may be null.
TCompanionExecutionConfigPtr BuildCompanionExecutionConfig(
    const TCompanionConfigPtr& userConfig,
    const std::string& clusterUrl,
    const NYPath::TYPath& pipelinePath,
    const NProfiling::TSolomonExporterConfigPtr& solomonExporterConfig = nullptr);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
