#pragma once

#include <library/cpp/yt/memory/ref_counted.h>

#include <util/system/types.h>

#include <functional>

namespace NYT::NTrigrep::NIO {

////////////////////////////////////////////////////////////////////////////////

using TReadAdvisor = std::function<void(i64 offset, i64 size)>;

struct ISequentialReader;

DECLARE_REFCOUNTED_CLASS(TFrameBufferPool)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
