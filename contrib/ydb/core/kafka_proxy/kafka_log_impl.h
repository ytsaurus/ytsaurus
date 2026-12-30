#pragma once

#include <contrib/ydb/library/actors/core/log.h>
#include <contrib/ydb/library/services/services.pb.h>
#include <contrib/ydb/public/sdk/cpp/src/library/kafka/kafka_log.h>

namespace NKafka {

inline NActors::NStructuredLog::TStructuredMessage LogPrefix() { return {}; }

}
