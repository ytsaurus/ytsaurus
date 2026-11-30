#pragma once

#include <utility>
#include <DBPoco/Message.h>
#include <Common/CurrentThread.h>

std::pair<DBPoco::Message::Priority, DB::LogsLevel> parseSyslogLevel(int level);
