#include "asm.h"

#define SEQUENCE_EXTRA(position, state, field) \
    movzbl 2(%rcx,state,8), %r14d; \
    sub %r14, position; \
    shrx position, %r10, %rdi; \
    bzhi %r14, %rdi, %rdi; \
    add 4(%rcx,state,8), %edi; \
    mov %edi, field

#define SEQUENCE_STATE(position, state, state32) \
    movzbl 3(%rcx,state,8), %r14d; \
    sub %r14, position; \
    shrx position, %r10, %rdi; \
    bzhi %r14, %rdi, %rdi; \
    movzwl (%rcx,state,8), state32; \
    add %rdi, state

#define SEQUENCE_LANE(position, literal, literal32, offset, offset32, match, match32, base) \
    mov position, %rsi; \
    shr $3, %rsi; \
    or $-8, position; \
    mov -7(%rsi), %r10; \
    SEQUENCE_EXTRA(position, offset, 8 base); \
    SEQUENCE_EXTRA(position, match, 4 base); \
    shrx position, -15(%rsi), %r14; \
    lea 8(position,%rsi,8), %rsi; \
    neg position; \
    shlx position, %r10, %r10; \
    or %r14, %r10; \
    movzbl 2(%rcx,literal,8), %r14d; \
    mov %r14, position; \
    neg position; \
    shrx position, %r10, %rdi; \
    bzhi %r14, %rdi, %rdi; \
    add 4(%rcx,literal,8), %edi; \
    mov %edi, base; \
    SEQUENCE_STATE(position, literal, literal32); \
    SEQUENCE_STATE(position, match, match32); \
    SEQUENCE_STATE(position, offset, offset32); \
    add %rsi, position

FAST_ZSTD_FUNCTION FastZstdDecodeSequencePairs
    FAST_ZSTD_PROLOGUE 32
    mov %rdi, 24(%rsp)
    mov FAST_ZSTD_PAIR_END(%rdi), %rax
    mov %rax, 0(%rsp)
    mov FAST_ZSTD_PAIR_FIRST_LIMIT(%rdi), %rax
    mov %rax, 8(%rsp)
    mov FAST_ZSTD_PAIR_SECOND_LIMIT(%rdi), %rax
    mov %rax, 16(%rsp)
    mov FAST_ZSTD_PAIR_ARENA(%rdi), %rcx
    mov FAST_ZSTD_PAIR_OUTPUT(%rdi), %r8
    mov FAST_ZSTD_PAIR_DISTANCE(%rdi), %r9
    mov FAST_ZSTD_PAIR_FIRST+FAST_ZSTD_LANE_POSITION(%rdi), %rbx
    mov FAST_ZSTD_PAIR_FIRST+FAST_ZSTD_LANE_LITERAL(%rdi), %r12
    mov FAST_ZSTD_PAIR_FIRST+FAST_ZSTD_LANE_OFFSET(%rdi), %r13
    mov FAST_ZSTD_PAIR_FIRST+FAST_ZSTD_LANE_MATCH(%rdi), %r15
    mov FAST_ZSTD_PAIR_SECOND+FAST_ZSTD_LANE_POSITION(%rdi), %rdx
    mov FAST_ZSTD_PAIR_SECOND+FAST_ZSTD_LANE_LITERAL(%rdi), %r11
    mov FAST_ZSTD_PAIR_SECOND+FAST_ZSTD_LANE_OFFSET(%rdi), %rbp
    mov FAST_ZSTD_PAIR_SECOND+FAST_ZSTD_LANE_MATCH(%rdi), %rax
    cmp 8(%rsp), %rbx
    jb 2f
    FAST_ZSTD_COVERAGE
    cmp 16(%rsp), %rdx
    jb 2f
    .p2align 5
1:
    FAST_ZSTD_COVERAGE
    SEQUENCE_LANE(%rbx, %r12, %r12d, %r13, %r13d, %r15, %r15d, (%r8))
    SEQUENCE_LANE(%rdx, %r11, %r11d, %rbp, %ebp, %rax, %eax, (%r8,%r9))
    add $12, %r8
    cmp 0(%rsp), %r8
    jae 2f
    FAST_ZSTD_COVERAGE
    cmp 8(%rsp), %rbx
    jb 2f
    FAST_ZSTD_COVERAGE
    cmp 16(%rsp), %rdx
    jae 1b
2:
    mov 24(%rsp), %rsi
    mov %r8, FAST_ZSTD_PAIR_OUTPUT(%rsi)
    mov %rbx, FAST_ZSTD_PAIR_FIRST+FAST_ZSTD_LANE_POSITION(%rsi)
    mov %r12, FAST_ZSTD_PAIR_FIRST+FAST_ZSTD_LANE_LITERAL(%rsi)
    mov %r13, FAST_ZSTD_PAIR_FIRST+FAST_ZSTD_LANE_OFFSET(%rsi)
    mov %r15, FAST_ZSTD_PAIR_FIRST+FAST_ZSTD_LANE_MATCH(%rsi)
    mov %rdx, FAST_ZSTD_PAIR_SECOND+FAST_ZSTD_LANE_POSITION(%rsi)
    mov %r11, FAST_ZSTD_PAIR_SECOND+FAST_ZSTD_LANE_LITERAL(%rsi)
    mov %rbp, FAST_ZSTD_PAIR_SECOND+FAST_ZSTD_LANE_OFFSET(%rsi)
    mov %rax, FAST_ZSTD_PAIR_SECOND+FAST_ZSTD_LANE_MATCH(%rsi)
    FAST_ZSTD_EPILOGUE 32
FAST_ZSTD_END_FUNCTION FastZstdDecodeSequencePairs

#define BLEND_CHUNK(length, matchOffset, literalOffset, outputOffset) \
    vmovd length, %xmm1; \
    vmovdqu matchOffset(%r15,%r9), %ymm0; \
    vpbroadcastb %xmm1, %ymm1; \
    vpcmpgtb %ymm2, %ymm1, %ymm1; \
    vpblendvb %ymm1, literalOffset(%rbp,%rsi), %ymm0, %ymm0; \
    vmovdqu %ymm0, outputOffset(%r15,%rcx)

#define COPY_CHUNK(matchOffset) \
    vmovdqu matchOffset(%r15,%r9), %ymm0; \
    vmovdqu %ymm0, 32+matchOffset(%r15,%rcx)

#define FAST_SPAN \
    BLEND_CHUNK(%edx, , , 32); \
    COPY_CHUNK(32); \
    COPY_CHUNK(64); \
    COPY_CHUNK(96)

#define SECOND_SPAN \
    COPY_CHUNK(128); \
    COPY_CHUNK(160); \
    COPY_CHUNK(192); \
    COPY_CHUNK(224)

FAST_ZSTD_FUNCTION FastZstdExecuteFastSequences
    FAST_ZSTD_PROLOGUE 8
    mov %rdi, 0(%rsp)
    vmovdqa .LIota(%rip), %ymm2
    mov FAST_ZSTD_EXECUTE_END(%rdi), %r12
    mov FAST_ZSTD_EXECUTE_INDEX(%rdi), %rax
    mov FAST_ZSTD_EXECUTE_LITERAL_END(%rdi), %rbp
    mov FAST_ZSTD_EXECUTE_LITERAL_INDEX(%rdi), %rsi
    mov FAST_ZSTD_EXECUTE_FRAME_START(%rdi), %r15
    mov FAST_ZSTD_EXECUTE_POSITION(%rdi), %rcx
    mov FAST_ZSTD_EXECUTE_REPEATS+8(%rdi), %rbx
    mov FAST_ZSTD_EXECUTE_REPEATS+16(%rdi), %r8
    mov FAST_ZSTD_EXECUTE_REPEATS(%rdi), %rdi
    movq (%r12,%rax), %r13
    movl 8(%r12,%rax), %r10d
    .p2align 5
1:
    movl %r13d, %edx
    shrq $32, %r13
    leaq (%r13,%rdx), %r14
    movq FAST_ZSTD_EXECUTE_READ_AHEAD(%r12,%rax), %r13
    movl %r10d, %r9d
    leaq -35(%r9), %r11
    cmpl $1, %edx
    adcl $-1, %r9d
    movq %rbx, %r10
    cmovneq %rdi, %rbx
    cmovneq %r10, %rdi
    cmpl $2, %r9d
    je 2f
    cmovaq %r10, %r8
    cmovaq %r11, %rdi
    movl FAST_ZSTD_EXECUTE_READ_AHEAD+8(%r12,%rax), %r10d
    movq %rcx, %r9
    subq %rdi, %r9
    jb 10f
    cmpl $32, %edx
    ja 3f
    cmpq $FAST_ZSTD_FAST_SEQUENCE_SPAN, %r14
    ja 6f
    FAST_ZSTD_COVERAGE
    FAST_SPAN
7:
    addq %rdx, %rsi
    jg 4f
    FAST_ZSTD_COVERAGE
    addq %r14, %rcx
    addq $12, %rax
    jnz 1b
    xorl %edx, %edx
    jmp 5f
6:
    cmpq $FAST_ZSTD_MEDIUM_SEQUENCE_SPAN, %r14
    ja 8f
    FAST_ZSTD_COVERAGE
    cmpq $-12, %rax
    jge 2f
    FAST_ZSTD_COVERAGE
    addq $12, %rax
    subq $12, %r12
    FAST_SPAN
    SECOND_SPAN
    jmp 7b
8:
    FAST_ZSTD_COVERAGE
    cmpq $FAST_ZSTD_LONG_MATCH_LIMIT, %r14
    ja 2f
    FAST_ZSTD_COVERAGE
    leaq 31(%r14), %r11
    shrq $7, %r11
    leaq (%r11,%r11,2), %r11
    shlq $2, %r11
    leaq (%rax,%r11), %r10
    testq %r10, %r10
    jns 2f
    movq %r10, %rax
    subq %r11, %r12
    FAST_SPAN
    SECOND_SPAN
    addq %r15, %r9
    leaq 32(%r15,%rcx), %r11
    movl $FAST_ZSTD_MEDIUM_SEQUENCE_SPAN, %r10d
9:
    FAST_ZSTD_COVERAGE
    vmovdqu (%r9,%r10), %ymm0
    vmovdqu %ymm0, (%r11,%r10)
    addq $32, %r10
    cmpq %r14, %r10
    jb 9b
    movl FAST_ZSTD_EXECUTE_READ_AHEAD+8(%r12,%rax), %r10d
    jmp 7b
3:
    FAST_ZSTD_COVERAGE
    cmpl $64, %edx
    ja 2f
    FAST_ZSTD_COVERAGE
    cmpq $FAST_ZSTD_LONG_LITERAL_SPAN, %r14
    ja 2f
    FAST_ZSTD_COVERAGE
    cmpq $-32, %rsi
    jg 2f
    FAST_ZSTD_COVERAGE
    cmpq $-24, %rax
    jge 2f
    FAST_ZSTD_COVERAGE
    addq $24, %rax
    subq $24, %r12
    vmovdqu (%rbp,%rsi), %ymm0
    vmovdqu %ymm0, 32(%r15,%rcx)
    leal -32(%edx), %r11d
    BLEND_CHUNK(%r11d, 32, 32, 64)
    COPY_CHUNK(64)
    COPY_CHUNK(96)
    SECOND_SPAN
    COPY_CHUNK(256)
    jmp 7b
10:
    FAST_ZSTD_COVERAGE
    leaq 32(%rdi), %r11
    cmpq $31, %r11
    ja 2f
    FAST_ZSTD_COVERAGE
    testq %r11, %r11
    jz 2f
    FAST_ZSTD_COVERAGE
    cmpq %r11, %rdx
    ja 2f
    FAST_ZSTD_COVERAGE
    cmpq $32, %r14
    ja 2f
    BLEND_CHUNK(%edx, , , 32)
    cmpq $16, %r11
    jae 11f
    FAST_ZSTD_COVERAGE
    leaq .LShortOffsetPatterns(%rip), %r9
    shlq $5, %r11
    vpermq $0x44, %ymm0, %ymm0
    vpshufb (%r9,%r11), %ymm0, %ymm0
    vmovdqu %ymm0, 32(%r15,%rcx)
    jmp 7b
11:
    FAST_ZSTD_COVERAGE
    addq %rcx, %r11
    vmovdqu %ymm0, 32(%r15,%r11)
    jmp 7b
2:
    movl $1, %edx
    jmp 5f
4:
    movl $2, %edx
5:
    mov 0(%rsp), %r9
    mov %r12, FAST_ZSTD_EXECUTE_END(%r9)
    mov %rax, FAST_ZSTD_EXECUTE_INDEX(%r9)
    mov %rsi, FAST_ZSTD_EXECUTE_LITERAL_INDEX(%r9)
    mov %rcx, FAST_ZSTD_EXECUTE_POSITION(%r9)
    mov %rdi, FAST_ZSTD_EXECUTE_REPEATS(%r9)
    mov %rbx, FAST_ZSTD_EXECUTE_REPEATS+8(%r9)
    mov %r8, FAST_ZSTD_EXECUTE_REPEATS+16(%r9)
    mov %edx, %eax
    vzeroupper
    FAST_ZSTD_EPILOGUE 8
FAST_ZSTD_END_FUNCTION FastZstdExecuteFastSequences

.macro SHORT_OFFSET_PATTERN offset
    .irp index, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31
    .byte \index % \offset
    .endr
.endm

    .section .rodata
    .p2align 5
.LIota:
    .irp index, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31
    .byte \index
    .endr
.LShortOffsetPatterns:
    .zero 32
    .irp offset, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15
    SHORT_OFFSET_PATTERN \offset
    .endr

    .section .note.GNU-stack, "", @progbits
