#pragma once

#define FAST_ZSTD_LITERAL_BUFFER_DISTANCE 133120
#define FAST_ZSTD_HUFFMAN_SHIFT 53

#define FAST_ZSTD_FAST_SEQUENCE_SPAN 128
#define FAST_ZSTD_MEDIUM_SEQUENCE_SPAN 256
#define FAST_ZSTD_LONG_LITERAL_SPAN 288
#define FAST_ZSTD_LONG_MATCH_LIMIT 131072
#define FAST_ZSTD_EXECUTE_READ_AHEAD 12

#define FAST_ZSTD_HUFFMAN_POINTERS 0
#define FAST_ZSTD_HUFFMAN_BITS 64
#define FAST_ZSTD_HUFFMAN_FIRST_ENTRIES 128
#define FAST_ZSTD_HUFFMAN_SECOND_ENTRIES 136
#define FAST_ZSTD_HUFFMAN_LOW 144
#define FAST_ZSTD_HUFFMAN_LIMIT 152
#define FAST_ZSTD_HUFFMAN_STRIDE 160

#define FAST_ZSTD_PAIR_ARENA 0
#define FAST_ZSTD_PAIR_OUTPUT 8
#define FAST_ZSTD_PAIR_END 16
#define FAST_ZSTD_PAIR_DISTANCE 24
#define FAST_ZSTD_PAIR_FIRST_LIMIT 32
#define FAST_ZSTD_PAIR_SECOND_LIMIT 40
#define FAST_ZSTD_PAIR_FIRST 48
#define FAST_ZSTD_PAIR_SECOND 80

#define FAST_ZSTD_LANE_POSITION 0
#define FAST_ZSTD_LANE_LITERAL 8
#define FAST_ZSTD_LANE_OFFSET 16
#define FAST_ZSTD_LANE_MATCH 24

#define FAST_ZSTD_EXECUTE_END 0
#define FAST_ZSTD_EXECUTE_INDEX 8
#define FAST_ZSTD_EXECUTE_LITERAL_END 16
#define FAST_ZSTD_EXECUTE_LITERAL_INDEX 24
#define FAST_ZSTD_EXECUTE_FRAME_START 32
#define FAST_ZSTD_EXECUTE_POSITION 40
#define FAST_ZSTD_EXECUTE_REPEATS 48

#if defined(__ASSEMBLER__)

.macro FAST_ZSTD_FUNCTION name
    .text
    .globl \name
    .hidden \name
    .type \name, @function
    .p2align 5
\name:
    .cfi_startproc
.endm

.macro FAST_ZSTD_END_FUNCTION name
    .cfi_endproc
    .size \name, . - \name
#if defined(FAST_ZSTD_ASM_COVERAGE)
    .pushsection __libfuzzer_extra_counters, "aw", @progbits
    .p2align 3
    .popsection
#endif
.endm

.macro FAST_ZSTD_COVERAGE
#if defined(FAST_ZSTD_ASM_COVERAGE)
    .pushsection __libfuzzer_extra_counters, "aw", @progbits
.LFastZstdCounter\@:
    .byte 0
    .popsection
    movb $1, .LFastZstdCounter\@(%rip)
#endif
.endm

.macro FAST_ZSTD_PROLOGUE frame
    push %rbp
    .cfi_def_cfa_offset 16
    .cfi_offset %rbp, -16
    push %rbx
    .cfi_def_cfa_offset 24
    .cfi_offset %rbx, -24
    push %r12
    .cfi_def_cfa_offset 32
    .cfi_offset %r12, -32
    push %r13
    .cfi_def_cfa_offset 40
    .cfi_offset %r13, -40
    push %r14
    .cfi_def_cfa_offset 48
    .cfi_offset %r14, -48
    push %r15
    .cfi_def_cfa_offset 56
    .cfi_offset %r15, -56
    sub $\frame, %rsp
    .cfi_def_cfa_offset 56 + \frame
.endm

.macro FAST_ZSTD_EPILOGUE frame
    add $\frame, %rsp
    .cfi_def_cfa_offset 56
    pop %r15
    .cfi_def_cfa_offset 48
    pop %r14
    .cfi_def_cfa_offset 40
    pop %r13
    .cfi_def_cfa_offset 32
    pop %r12
    .cfi_def_cfa_offset 24
    pop %rbx
    .cfi_def_cfa_offset 16
    pop %rbp
    .cfi_def_cfa_offset 8
    ret
.endm

#else

#include "sequences.h"

#include <library/cpp/yt/misc/enum.h>

#include <array>
#include <cstddef>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

struct TEightHuffmanStreamsState
{
    std::array<const ui8*, 8> Pointers{};
    std::array<ui64, 8> Bits{};
    const ui16* FirstEntries = nullptr;
    const ui16* SecondEntries = nullptr;
    ui8* Low = nullptr;
    ui8* Limit = nullptr;
    size_t Stride = 0;
};

struct TSequenceLaneState
{
    ui64 Position = 0;
    ui64 LiteralState = 0;
    ui64 OffsetState = 0;
    ui64 MatchState = 0;
};

struct TSequencePairState
{
    const TSeqEntry* Arena = nullptr;
    TSeq* Output = nullptr;
    const TSeq* End = nullptr;
    i64 SecondDistance = 0;
    ui64 FirstLimit = 0;
    ui64 SecondLimit = 0;
    TSequenceLaneState First;
    TSequenceLaneState Second;
};

DEFINE_ENUM(EFastSequenceExit,
    ((End)(0))
    ((Slow)(1))
    ((LiteralOverflow)(2))
);

struct TFastSequencesState
{
    const TSeq* End = nullptr;
    i64 Index = 0;
    const char* LiteralEnd = nullptr;
    i64 LiteralIndex = 0;
    char* FrameStart = nullptr;
    ui64 Position = 0;
    std::array<ui64, 3> Repeats{};
};

extern "C" void FastZstdDecodeEightHuffmanStreams(TEightHuffmanStreamsState* state);
extern "C" void FastZstdDecodeSequencePairs(TSequencePairState* state);
extern "C" EFastSequenceExit FastZstdExecuteFastSequences(TFastSequencesState* state);

////////////////////////////////////////////////////////////////////////////////

static_assert(offsetof(TEightHuffmanStreamsState, Pointers) == FAST_ZSTD_HUFFMAN_POINTERS);
static_assert(offsetof(TEightHuffmanStreamsState, Bits) == FAST_ZSTD_HUFFMAN_BITS);
static_assert(offsetof(TEightHuffmanStreamsState, FirstEntries) == FAST_ZSTD_HUFFMAN_FIRST_ENTRIES);
static_assert(offsetof(TEightHuffmanStreamsState, SecondEntries) == FAST_ZSTD_HUFFMAN_SECOND_ENTRIES);
static_assert(offsetof(TEightHuffmanStreamsState, Low) == FAST_ZSTD_HUFFMAN_LOW);
static_assert(offsetof(TEightHuffmanStreamsState, Limit) == FAST_ZSTD_HUFFMAN_LIMIT);
static_assert(offsetof(TEightHuffmanStreamsState, Stride) == FAST_ZSTD_HUFFMAN_STRIDE);

static_assert(offsetof(TSequencePairState, Arena) == FAST_ZSTD_PAIR_ARENA);
static_assert(offsetof(TSequencePairState, Output) == FAST_ZSTD_PAIR_OUTPUT);
static_assert(offsetof(TSequencePairState, End) == FAST_ZSTD_PAIR_END);
static_assert(offsetof(TSequencePairState, SecondDistance) == FAST_ZSTD_PAIR_DISTANCE);
static_assert(offsetof(TSequencePairState, FirstLimit) == FAST_ZSTD_PAIR_FIRST_LIMIT);
static_assert(offsetof(TSequencePairState, SecondLimit) == FAST_ZSTD_PAIR_SECOND_LIMIT);
static_assert(offsetof(TSequencePairState, First) == FAST_ZSTD_PAIR_FIRST);
static_assert(offsetof(TSequencePairState, Second) == FAST_ZSTD_PAIR_SECOND);
static_assert(offsetof(TSequenceLaneState, Position) == FAST_ZSTD_LANE_POSITION);
static_assert(offsetof(TSequenceLaneState, LiteralState) == FAST_ZSTD_LANE_LITERAL);
static_assert(offsetof(TSequenceLaneState, OffsetState) == FAST_ZSTD_LANE_OFFSET);
static_assert(offsetof(TSequenceLaneState, MatchState) == FAST_ZSTD_LANE_MATCH);

static_assert(offsetof(TFastSequencesState, End) == FAST_ZSTD_EXECUTE_END);
static_assert(offsetof(TFastSequencesState, Index) == FAST_ZSTD_EXECUTE_INDEX);
static_assert(offsetof(TFastSequencesState, LiteralEnd) == FAST_ZSTD_EXECUTE_LITERAL_END);
static_assert(offsetof(TFastSequencesState, LiteralIndex) == FAST_ZSTD_EXECUTE_LITERAL_INDEX);
static_assert(offsetof(TFastSequencesState, FrameStart) == FAST_ZSTD_EXECUTE_FRAME_START);
static_assert(offsetof(TFastSequencesState, Position) == FAST_ZSTD_EXECUTE_POSITION);
static_assert(offsetof(TFastSequencesState, Repeats) == FAST_ZSTD_EXECUTE_REPEATS);

static_assert(sizeof(TSeqEntry) == 8 && offsetof(TSeqEntry, NextState) == 0 && offsetof(TSeqEntry, ExtraBits) == 2 && offsetof(TSeqEntry, NbBits) == 3 && offsetof(TSeqEntry, Base) == 4);
static_assert(sizeof(TSeq) == 12 && offsetof(TSeq, LitLength) == 0 && offsetof(TSeq, MatchLength) == 4 && offsetof(TSeq, OffsetValue) == 8);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail

#endif
