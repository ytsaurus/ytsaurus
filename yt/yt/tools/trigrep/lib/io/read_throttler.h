#pragma once

#include <yt/yt/tools/trigrep/lib/search.h>

namespace NYT::NTrigrep::NIO {

////////////////////////////////////////////////////////////////////////////////

//! Returns a throttler that only invokes the read callback.
const TReadThrottler& GetDefaultReadThrottler();

//! The returned reference may alias |readThrottler|.
const TReadThrottler& GetReadThrottlerOrDefault(const TReadThrottler& readThrottler);

i64 PreadWithThrottler(
    const TFile& file,
    void* buffer,
    i64 size,
    i64 offset,
    EReadSource source,
    const TReadThrottler& readThrottler);

void PrefetchWithThrottler(
    const TFile& file,
    i64 offset,
    i64 size,
    EReadSource source,
    const TReadThrottler& readThrottler);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
