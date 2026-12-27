#include "read_throttler.h"

#include <util/system/platform.h>

#if defined(_linux_) && defined(_64_)
#include <asm/unistd.h>

#include <linux/fs.h>

#include <sys/uio.h>

#include <unistd.h>
#endif

namespace NYT::NTrigrep::NIO {

////////////////////////////////////////////////////////////////////////////////

namespace {

#if defined(__NR_preadv2) && defined(_linux_) && defined(_64_) && defined(RWF_NOWAIT)

bool IsPageCached(const TFile& file, i64 offset)
{
    char byte;
    iovec vector{.iov_base = &byte, .iov_len = 1};
    return ::syscall(__NR_preadv2, file.GetHandle(), &vector, /*vlen*/ 1, offset, /*posHigh*/ 0, RWF_NOWAIT) == 1;
}

#endif

void PrefetchUncachedRange(const TFile& file, i64 offset, i64 size)
{
    if (size <= 0) {
        return;
    }
#if defined(__NR_preadv2) && defined(_linux_) && defined(_64_) && defined(RWF_NOWAIT)
    if (IsPageCached(file, offset) && IsPageCached(file, offset + size - 1)) {
        return;
    }
#endif
    file.PrefetchCache(offset, size, /*wait*/ false);
}

template <class TRead>
i64 ReadWithThrottler(EReadSource source, const TReadThrottler& readThrottler, TRead readCallback)
{
    i64 bytesRead = 0;
    GetReadThrottlerOrDefault(readThrottler)(source, [&] {
        bytesRead = readCallback();
        return bytesRead;
    });
    return bytesRead;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

const TReadThrottler& GetDefaultReadThrottler()
{
    static const TReadThrottler DefaultReadThrottler = [] (
        EReadSource,
        TReadCallback readCallback)
    {
        readCallback();
    };
    return DefaultReadThrottler;
}

const TReadThrottler& GetReadThrottlerOrDefault(const TReadThrottler& readThrottler)
{
    return readThrottler ? readThrottler : GetDefaultReadThrottler();
}

i64 PreadWithThrottler(
    const TFile& file,
    void* buffer,
    i64 size,
    i64 offset,
    EReadSource source,
    const TReadThrottler& readThrottler)
{
    return ReadWithThrottler(source, readThrottler, [&] {
        return file.Pread(buffer, size, offset);
    });
}

void PrefetchWithThrottler(
    const TFile& file,
    i64 offset,
    i64 size,
    EReadSource source,
    const TReadThrottler& readThrottler)
{
    ReadWithThrottler(source, readThrottler, [&] () -> i64 {
        if (source == EReadSource::Input) {
            PrefetchUncachedRange(file, offset, size);
        } else {
            file.PrefetchCache(offset, size, /*wait*/ false);
        }
        return 0;
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
