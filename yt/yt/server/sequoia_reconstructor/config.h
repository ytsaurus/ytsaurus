#pragma once

#include "private.h"

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/core/ytree/public.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/cpp/mapreduce/interface/fwd.h>

namespace NYT::NSequoiaReconstructor {

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TFileOutputConfig);

struct TFileOutputConfig
    : public NYTree::TYsonStruct
{
    std::string FileName;
    bool TextYsonOutputFormat;

    REGISTER_YSON_STRUCT(TFileOutputConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFileOutputConfig);

////////////////////////////////////////////////////////////////////////////////

struct TCellReplayState
    : public NYTree::TYsonStructLite
{
    int SegmentId;
    i64 SequenceNumber;

    REGISTER_YSON_STRUCT_LITE(TCellReplayState);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TSingleCellSequoiaReconstructorConfig);

struct TSingleCellSequoiaReconstructorConfig
    : public NYTree::TYsonStruct
{
    std::string MasterConfigPath;
    std::string SnapshotPath;
    std::vector<std::string> ChangelogPaths;
    std::optional<TCellReplayState> ConsistentState;

    THashMap<EOutputTableType, TFileOutputConfigPtr> TablesOutput;

    REGISTER_YSON_STRUCT(TSingleCellSequoiaReconstructorConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSingleCellSequoiaReconstructorConfig);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TCellConfig);

struct TCellConfig
    : public NYTree::TYsonStruct
{
    NObjectClient::TCellTag CellTag;

    TYPath SnapshotYPath;
    TYPath ConfigYPath;
    std::vector<TYPath> ChangelogYPaths;
    std::optional<TCellReplayState> ConsistentState;

    REGISTER_YSON_STRUCT(TCellConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCellConfig);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TJobConfig);

struct TJobConfig
    : public NYTree::TYsonStruct
{
    int JobCount;
    double CpuLimit;
    TDuration TimeLimit;
    i64 MemoryLimit;
    NYTree::IMapNodePtr DiskRequest;

    REGISTER_YSON_STRUCT(TJobConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobConfig);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TMulticellMapReduceSequoiaReconstructorConfig);

struct TMulticellMapReduceSequoiaReconstructorConfig
    : public NYTree::TYsonStruct
{
    std::string ClusterName;
    std::optional<std::string> Pool;
    std::optional<TYPath> JobBinaryYPath;

    std::vector<TCellConfigPtr> Cells;

    TYPath WorkdirYPath;
    THashMap<EOutputTableType, TYPath> TablePaths;

    bool RequireUniqueKeys;

    TJobConfigPtr Mapper;
    int MaxFailedJobCount;

    REGISTER_YSON_STRUCT(TMulticellMapReduceSequoiaReconstructorConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMulticellMapReduceSequoiaReconstructorConfig);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TYtMapJobConfig);

struct TYtMapJobConfig
    : public NYTree::TYsonStruct
{
    std::string MasterConfigFile;
    std::string SnapshotFile;
    std::vector<std::string> ChangelogFiles;
    std::optional<TCellReplayState> ConsistentState;

    int JobCount;
    int JobIndex;

    THashMap<EOutputTableType, int> TableIndexes;

    REGISTER_YSON_STRUCT(TYtMapJobConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TYtMapJobConfig);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSequoiaReconstructor
