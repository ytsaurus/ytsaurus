#include "frame_buffer_pool.h"

#include <library/cpp/yt/assert/assert.h>

#include <util/generic/size_literals.h>

#include <util/system/align.h>

namespace NYT::NTrigrep::NIO {

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr i64 BufferSizeStep = 64_KB;

} // namespace

////////////////////////////////////////////////////////////////////////////////

TFrameBuffer::TFrameBuffer(TFrameBufferPoolPtr pool, TSharedMutableRef data, TSequentialThreadId owner)
    : Data_(std::move(data))
    , Pool_(std::move(pool))
    , Owner_(owner)
{ }

TFrameBuffer::TFrameBuffer(TFrameBuffer&& other) noexcept
    : Data_(std::move(other.Data_))
    , Pool_(std::move(other.Pool_))
    , Owner_(other.Owner_)
{ }

TFrameBuffer& TFrameBuffer::operator=(TFrameBuffer&& other) noexcept
{
    TFrameBuffer previous(std::move(*this));
    Data_ = std::move(other.Data_);
    Pool_ = std::move(other.Pool_);
    Owner_ = other.Owner_;
    return *this;
}

TFrameBuffer::~TFrameBuffer()
{
    if (Pool_) {
        Pool_->Return(std::move(Data_), Owner_);
    }
}

////////////////////////////////////////////////////////////////////////////////

TFrameBufferPool::TFrameBufferPool(int maxBuffersPerThread)
    : MaxBuffersPerThread_(maxBuffersPerThread)
{
    YT_VERIFY(MaxBuffersPerThread_ > 0);
}

TFrameBuffer TFrameBufferPool::Acquire(i64 size)
{
    auto thread = GetSequentialThreadId();
    auto data = TryTakeCachedBuffer(thread, size);
    if (!data) {
        data = TSharedMutableRef::Allocate(AlignUp(size, BufferSizeStep), {.InitializeStorage = false});
    }

    return TFrameBuffer(MakeStrong(this), std::move(data), thread);
}

void TFrameBufferPool::Return(TSharedMutableRef data, TSequentialThreadId owner)
{
    TSharedMutableRef evicted;
    {
        auto guard = Guard(Lock_);
        auto& buffers = GetOrCreateThreadBuffers(owner)->Buffers;
        if (std::ssize(buffers) >= MaxBuffersPerThread_) {
            evicted = std::move(buffers.front());
            buffers.erase(buffers.begin());
        }

        buffers.push_back(std::move(data));
    }
}

TSharedMutableRef TFrameBufferPool::TryTakeCachedBuffer(TSequentialThreadId thread, i64 size)
{
    std::vector<TSharedMutableRef> tooSmallBuffers;
    auto guard = Guard(Lock_);
    auto& buffers = GetOrCreateThreadBuffers(thread)->Buffers;
    for (auto it = buffers.rbegin(); it != buffers.rend(); ++it) {
        if (std::ssize(*it) >= size) {
            auto data = std::move(*it);
            buffers.erase(std::next(it).base());
            return data;
        }
    }
    tooSmallBuffers.swap(buffers);
    return {};
}

TFrameBufferPool::TThreadBuffers* TFrameBufferPool::GetOrCreateThreadBuffers(TSequentialThreadId thread)
{
    for (auto& threadBuffers : Threads_) {
        if (threadBuffers.Thread == thread) {
            return &threadBuffers;
        }
    }
    Threads_.push_back({.Thread = thread});
    return &Threads_.back();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
