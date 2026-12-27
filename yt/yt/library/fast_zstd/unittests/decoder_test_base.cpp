#include "decoder_test_base.h"

#include <library/cpp/yt/assert/assert.h>

#include <sys/mman.h>

#include <algorithm>
#include <exception>
#include <string>
#include <unistd.h>

namespace NYT::NFastZstd {

////////////////////////////////////////////////////////////////////////////////

namespace {

template <class TDecode>
void ExpectThrowsCorrupt(TDecode decode)
{
    try {
        decode();
        ADD_FAILURE() << "Frame was decoded";
    } catch (const TFastZstdUnsupported& ex) {
        ADD_FAILURE() << "Frame was rejected as unsupported: " << ex.what();
    } catch (const std::runtime_error&) {
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TGuardedBuffer::~TGuardedBuffer()
{
    Release();
}

char* TGuardedBuffer::PlaceBeforeGuard(size_t size)
{
    return Reserve(size) + Capacity_ - size;
}

char* TGuardedBuffer::PlaceAfterGuard(size_t size)
{
    return Reserve(size);
}

char* TGuardedBuffer::Reserve(size_t size)
{
    if (!Mapping_ || size > Capacity_) {
        Release();
        PageSize_ = static_cast<size_t>(sysconf(_SC_PAGESIZE));
        Capacity_ = std::max<size_t>((size + PageSize_ - 1) / PageSize_, 1) * PageSize_;
        void* mapping = mmap(nullptr, Capacity_ + 2 * PageSize_, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        YT_VERIFY(mapping != MAP_FAILED);
        Mapping_ = static_cast<char*>(mapping);
        YT_VERIFY(mprotect(Mapping_, PageSize_, PROT_NONE) == 0);
        YT_VERIFY(mprotect(Mapping_ + PageSize_ + Capacity_, PageSize_, PROT_NONE) == 0);
    }
    return Mapping_ + PageSize_;
}

void TGuardedBuffer::Release()
{
    if (Mapping_) {
        YT_VERIFY(munmap(Mapping_, Capacity_ + 2 * PageSize_) == 0);
        Mapping_ = nullptr;
    }
}

////////////////////////////////////////////////////////////////////////////////

void TFastZstdDecoderTest::SetUp()
{
    if (!IsSupported()) {
        GTEST_SKIP() << "CPU lacks the features of the fast decoder";
    }
    Decoder_ = CreateFastZstdDecoder();
}

TStringBuf TFastZstdDecoderTest::DecodeNextToGuardPages(TStringBuf frame, i64 contentSize, i64 padding)
{
    i64 capacity = contentSize + padding;
    char* output = GuardedOutput_.PlaceBeforeGuard(capacity);
    auto decodeAt = [&] (char* input) {
        std::copy(frame.begin(), frame.end(), input);
        return TStringBuf(output, Decoder_->Decode({input, frame.size()}, {output, static_cast<size_t>(capacity)}));
    };
    std::string afterGuard;
    try {
        afterGuard = std::string(decodeAt(GuardedInput_.PlaceAfterGuard(frame.size())));
    } catch (const std::exception& afterGuardError) {
        try {
            decodeAt(GuardedInput_.PlaceBeforeGuard(frame.size()));
            ADD_FAILURE() << "Frame was decoded before a guard page but rejected after one: " << afterGuardError.what();
        } catch (const std::exception&) {
        }
        throw;
    }
    try {
        auto beforeGuard = decodeAt(GuardedInput_.PlaceBeforeGuard(frame.size()));
        EXPECT_TRUE(beforeGuard == afterGuard) << "Frame was decoded differently before and after a guard page";
        return beforeGuard;
    } catch (const std::exception& beforeGuardError) {
        ADD_FAILURE() << "Frame was decoded after a guard page but rejected before one: " << beforeGuardError.what();
        throw;
    }
}

std::string TFastZstdDecoderTest::Decode(TStringBuf frame)
{
    auto contentSize = TryGetContentSize({frame.data(), frame.size()});
    if (!contentSize) {
        ADD_FAILURE() << "Content size is unknown";
        return {};
    }
    return std::string(DecodeNextToGuardPages(frame, *contentSize));
}

void TFastZstdDecoderTest::ExpectDecodes(TStringBuf frame, TStringBuf expected)
{
    auto actual = Decode(frame);
    EXPECT_EQ(actual.size(), expected.size());
    EXPECT_TRUE(actual == expected);
    EXPECT_EQ(DecompressWithLibzstd(frame, std::ssize(expected)), std::string(expected));
}

void TFastZstdDecoderTest::ExpectCorrupt(TStringBuf frame, i64 contentSize, i64 padding)
{
    ExpectThrowsCorrupt([&] {
        DecodeNextToGuardPages(frame, contentSize, padding);
    });
}

void TFastZstdDecoderTest::ExpectCorrupt(const std::vector<char>& frame, std::vector<char>* output)
{
    ExpectThrowsCorrupt([&] {
        Decoder_->Decode({frame.data(), frame.size()}, {output->data(), output->size()});
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd
