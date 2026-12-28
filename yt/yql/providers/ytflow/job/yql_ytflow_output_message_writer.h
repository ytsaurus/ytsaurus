#pragma once

#include "yql_ytflow_timing_guard.h"
#include "yql_ytflow_utils.h"

#include <yql/essentials/public/udf/udf_value.h>

#include <yt/yql/providers/ytflow/codec/yql_ytflow_output_codec.h>

#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/flow/library/cpp/common/message.h>

#include <yt/yt/library/profiling/sensor.h>

#include <util/generic/hash.h>
#include <util/generic/noncopyable.h>
#include <util/generic/ptr.h>
#include <util/generic/strbuf.h>
#include <util/generic/vector.h>


namespace NYql::NYtflow {

class TOutputMessageWriter
    : private TNonCopyable
{
public:
    TOutputMessageWriter(
        const NKikimr::NMiniKQL::TType* outputItemType,
        THashMap<ui32, TOutputInfo> outputInfosByOutputIndex,
        const NYT::NProfiling::TProfiler& profiler);

    TOutputMessageWriter(TOutputMessageWriter&&) = delete;
    TOutputMessageWriter& operator=(TOutputMessageWriter&&) = delete;

    // Must be called under the computation graph's allocator guard.
    void Write(
        NUdf::TUnboxedValue unboxedValue,
        TVector<NYT::NFlow::TMessage>& messages);

    void Write(
        NUdf::TUnboxedValue unboxedValue,
        NYT::NFlow::TSystemTimestamp eventTimestamp,
        TVector<NYT::NFlow::TMessage>& messages);

private:
    struct TOutput
    {
        TOutputInfo Info;
        NYT::NTableClient::TRowBufferPtr RowBuffer;
        THolder<NCodec::IRowOutputCodec> Codec;
    };

    const bool IsVariantOutput;
    TVector<TOutput> Outputs;

    NYT::NProfiling::TTimeCounter OutputCodecCpuTimeCounter;
    NYT::NProfiling::TTimeCounter OutputCodecVCpuTimeCounter;
    TCpuVCpuTimeCounter OutputCodecCpuVCpuTimeCounter;
};

} // namespace NYql::NYtflow
