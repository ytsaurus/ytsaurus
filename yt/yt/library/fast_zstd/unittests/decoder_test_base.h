#pragma once

#include "frame_builder.h"

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/library/fast_zstd/decoder.h>

#include <memory>

namespace NYT::NFastZstd {

////////////////////////////////////////////////////////////////////////////////

class TGuardedBuffer
{
public:
    TGuardedBuffer() = default;
    TGuardedBuffer(const TGuardedBuffer&) = delete;
    TGuardedBuffer& operator=(const TGuardedBuffer&) = delete;
    ~TGuardedBuffer();

    char* PlaceBeforeGuard(size_t size);
    char* PlaceAfterGuard(size_t size);

private:
    char* Mapping_ = nullptr;
    size_t Capacity_ = 0;
    size_t PageSize_ = 0;

    char* Reserve(size_t size);
    void Release();
};

////////////////////////////////////////////////////////////////////////////////

class TFastZstdDecoderTest
    : public ::testing::Test
{
protected:
    std::unique_ptr<IFastZstdDecoder> Decoder_;

    void SetUp() override;

    TStringBuf DecodeNextToGuardPages(TStringBuf frame, i64 contentSize, i64 padding = OutputPadding);
    std::string Decode(TStringBuf frame);
    void ExpectDecodes(TStringBuf frame, TStringBuf expected);
    void ExpectCorrupt(TStringBuf frame, i64 contentSize, i64 padding = OutputPadding);
    void ExpectCorrupt(const std::vector<char>& frame, std::vector<char>* output);

private:
    TGuardedBuffer GuardedInput_;
    TGuardedBuffer GuardedOutput_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd
