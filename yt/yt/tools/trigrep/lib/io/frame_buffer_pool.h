#pragma once

#include "public.h"

#include <library/cpp/yt/memory/ref.h>

#include <library/cpp/yt/system/spin_lock.h>
#include <library/cpp/yt/system/thread_id.h>

#include <library/cpp/yt/misc/property.h>

#include <vector>

namespace NYT::NTrigrep::NIO {

////////////////////////////////////////////////////////////////////////////////

class TFrameBuffer
{
public:
    DEFINE_BYREF_RO_PROPERTY(TSharedMutableRef, Data);

public:
    TFrameBuffer() = default;
    TFrameBuffer(TFrameBuffer&& other) noexcept;
    TFrameBuffer& operator=(TFrameBuffer&& other) noexcept;
    ~TFrameBuffer();

private:
    friend class TFrameBufferPool;

    TFrameBufferPoolPtr Pool_;
    TSequentialThreadId Owner_ = InvalidSequentialThreadId;

    TFrameBuffer(TFrameBufferPoolPtr pool, TSharedMutableRef data, TSequentialThreadId owner);
};

class TFrameBufferPool
    : public TRefCounted
{
public:
    explicit TFrameBufferPool(int maxBuffersPerThread);

    TFrameBuffer Acquire(i64 size);

private:
    friend class TFrameBuffer;

    struct TThreadBuffers
    {
        TSequentialThreadId Thread = InvalidSequentialThreadId;
        std::vector<TSharedMutableRef> Buffers;
    };

    const int MaxBuffersPerThread_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    std::vector<TThreadBuffers> Threads_;

    void Return(TSharedMutableRef data, TSequentialThreadId owner);
    TSharedMutableRef TryTakeCachedBuffer(TSequentialThreadId thread, i64 size);
    TThreadBuffers* GetOrCreateThreadBuffers(TSequentialThreadId thread);
};

DEFINE_REFCOUNTED_TYPE(TFrameBufferPool)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
