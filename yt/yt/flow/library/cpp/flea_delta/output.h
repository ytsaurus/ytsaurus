#pragma once

#include "private.h"

#include <util/generic/buffer.h>
#include <util/generic/string.h>

#include <algorithm>
#include <cstring>
#include <span>
#include <utility>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

class TOutput
{
public:
    explicit TOutput(size_t limit, TBuffer* buffer = nullptr)
        : Limit_(limit)
        , Buffer_(buffer)
    {
    }

    TOutput(const TOutput&) = delete;
    TOutput& operator=(const TOutput&) = delete;

    size_t Size() const
    {
        return Used_;
    }

    Y_FORCE_INLINE void ValidateSpace(size_t count) const
    {
        if (Y_UNLIKELY(count > Limit_ - Size())) {
            TooLarge();
        }
    }

    static constexpr size_t Padding = 16;

    void Reserve(size_t size, size_t padding = 0)
    {
        const size_t needed = std::min(size, Limit_) + padding;
        if (needed > Owned_.size()) {
            if (Buffer_) {
                Buffer_->Reserve(needed);
                Buffer_->Resize(Buffer_->Capacity());
                Owned_ = {Buffer_->Data(), Buffer_->Size()};
            } else {
                ResizeUninitialized(String_, needed);
                Owned_ = {String_.data(), needed};
            }
        }
    }

    Y_FORCE_INLINE void Append(std::string_view bytes)
    {
        if (!bytes.empty()) {
            std::memcpy(Extend(bytes.size()), bytes.data(), bytes.size());
        }
    }

    std::string_view Slice(size_t start) const
    {
        return {Owned_.data() + start, Used_ - start};
    }

    Y_FORCE_INLINE char* Extend(size_t count)
    {
        ValidateSpace(count);
        const auto start = Used_;
        if (Y_UNLIKELY(start + count > Owned_.size())) {
            Grow(start + count);
        }
        Used_ += count;
        return Owned_.data() + start;
    }

    // A short edit may write a whole word. Keep the extra bytes out of
    // the logical length, even when the caller supplied an exact limit.
    Y_FORCE_INLINE char* AppendEdit(std::string_view remaining, ui32 keep, ui32 add)
    {
        const auto count = keep + add;
        ValidateSpace(count);
        const auto start = Used_;
        Used_ += count;
        if (Y_UNLIKELY(Used_ + Padding > Owned_.size())) {
            Grow(Used_, Padding);
        }
        char* dst = Owned_.data() + start;
        if (keep <= Padding && remaining.size() >= Padding) {
            std::memcpy(dst, remaining.data(), Padding);
        } else if (keep) {
            std::memcpy(dst, remaining.data(), keep);
        }
        return dst + keep;
    }

    size_t BeginLength()
    {
        const auto offset = Used_;
        *Extend(1) = 0;
        return offset;
    }

    void EndLength(size_t offset)
    {
        const auto size = Used_ - offset - 1;
        if (size < 128) {
            Owned_[offset] = static_cast<char>(size);
        } else {
            EndLongLength(offset, size);
        }
    }

    std::string Take() &&
    {
        Y_ASSERT(!Buffer_);
        String_.resize(Used_);
        return std::move(String_);
    }

private:
    [[noreturn]] static Y_NO_INLINE void TooLarge()
    {
        THROW_ERROR_EXCEPTION("FleaDelta result exceeds the size limit");
    }

    Y_NO_INLINE void Grow(size_t size, size_t padding = 0)
    {
        // TBuffer already rounds its capacity up to a power of two.
        Reserve(Buffer_ ? size : std::max(size, Owned_.size() * 2), padding);
    }

    void EndLongLength(size_t offset, size_t size);

    const size_t Limit_;
    size_t Used_ = 0;
    TBuffer* const Buffer_;
    std::string String_;
    std::span<char> Owned_{String_.data(), 0};
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
