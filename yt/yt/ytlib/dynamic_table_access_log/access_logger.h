#pragma once

#include "public.h"

#include <yt/yt/client/table_client/public.h>

#include <yt/yt/core/ypath/public.h>

namespace NYT::NDynamicTableAccessLog {

////////////////////////////////////////////////////////////////////////////////

struct TAccessLogRecord
{
    std::string User;
    NTableClient::TTableId TableId;
    NYPath::TYPath TablePath;
    std::string Method;

    bool operator==(const TAccessLogRecord& other) const = default;
};

////////////////////////////////////////////////////////////////////////////////

struct IAccessLogger
    : public TRefCounted
{
    //! Thread affinity: any.
    virtual bool IsEnabled() const = 0;

    //! Thread affinity: any.
    virtual void LogAccess(const TAccessLogRecord& record) = 0;

    //! Thread affinity: any.
    virtual void Reconfigure(const TAccessLoggerConfigPtr& config) = 0;
};

DEFINE_REFCOUNTED_TYPE(IAccessLogger)

////////////////////////////////////////////////////////////////////////////////

IAccessLoggerPtr CreateAccessLogger(TAccessLoggerConfigPtr config);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDynamicTableAccessLog
