#include "asm.h"

#define HUFFMAN_SYMBOL(bits, table, address) \
    shrx %rbp, bits, %rax; \
    movzwl (table,%rax,2), %eax; \
    mov %ah, address; \
    shlx %rax, bits, bits

#define HUFFMAN_ROUND(offset) \
    HUFFMAN_SYMBOL(%rdi, %rsi, offset(%rbx)); \
    HUFFMAN_SYMBOL(%r8, %r13, offset+FAST_ZSTD_LITERAL_BUFFER_DISTANCE(%rbx)); \
    HUFFMAN_SYMBOL(%r9, %rsi, offset(%rbx,%rcx)); \
    HUFFMAN_SYMBOL(%r10, %r13, offset+FAST_ZSTD_LITERAL_BUFFER_DISTANCE(%rbx,%rcx)); \
    HUFFMAN_SYMBOL(%r11, %rsi, offset(%rbx,%rcx,2)); \
    HUFFMAN_SYMBOL(%r14, %r13, offset+FAST_ZSTD_LITERAL_BUFFER_DISTANCE(%rbx,%rcx,2)); \
    HUFFMAN_SYMBOL(%r12, %rsi, offset(%rbx,%rdx)); \
    HUFFMAN_SYMBOL(%r15, %r13, offset+FAST_ZSTD_LITERAL_BUFFER_DISTANCE(%rbx,%rdx))

#define HUFFMAN_REFILL(bits, pointer) \
    tzcnt bits, bits; \
    mov bits, %rax; \
    and $7, %eax; \
    shr $3, bits; \
    neg bits; \
    add pointer, bits; \
    mov bits, pointer; \
    mov (bits), bits; \
    or $1, bits; \
    shlx %rax, bits, bits

FAST_ZSTD_FUNCTION FastZstdDecodeEightHuffmanStreams
    FAST_ZSTD_PROLOGUE 80
    mov %rdi, 72(%rsp)
    mov FAST_ZSTD_HUFFMAN_LIMIT(%rdi), %rax
    mov %rax, 64(%rsp)
    mov FAST_ZSTD_HUFFMAN_POINTERS(%rdi), %rax
    mov %rax, 0(%rsp)
    mov FAST_ZSTD_HUFFMAN_POINTERS+8(%rdi), %rax
    mov %rax, 8(%rsp)
    mov FAST_ZSTD_HUFFMAN_POINTERS+16(%rdi), %rax
    mov %rax, 16(%rsp)
    mov FAST_ZSTD_HUFFMAN_POINTERS+24(%rdi), %rax
    mov %rax, 24(%rsp)
    mov FAST_ZSTD_HUFFMAN_POINTERS+32(%rdi), %rax
    mov %rax, 32(%rsp)
    mov FAST_ZSTD_HUFFMAN_POINTERS+40(%rdi), %rax
    mov %rax, 40(%rsp)
    mov FAST_ZSTD_HUFFMAN_POINTERS+48(%rdi), %rax
    mov %rax, 48(%rsp)
    mov FAST_ZSTD_HUFFMAN_POINTERS+56(%rdi), %rax
    mov %rax, 56(%rsp)
    mov FAST_ZSTD_HUFFMAN_BITS+8(%rdi), %r9
    mov FAST_ZSTD_HUFFMAN_BITS+16(%rdi), %r11
    mov FAST_ZSTD_HUFFMAN_BITS+24(%rdi), %r12
    mov FAST_ZSTD_HUFFMAN_BITS+32(%rdi), %r8
    mov FAST_ZSTD_HUFFMAN_BITS+40(%rdi), %r10
    mov FAST_ZSTD_HUFFMAN_BITS+48(%rdi), %r14
    mov FAST_ZSTD_HUFFMAN_BITS+56(%rdi), %r15
    mov FAST_ZSTD_HUFFMAN_FIRST_ENTRIES(%rdi), %rsi
    mov FAST_ZSTD_HUFFMAN_SECOND_ENTRIES(%rdi), %r13
    mov FAST_ZSTD_HUFFMAN_LOW(%rdi), %rbx
    mov FAST_ZSTD_HUFFMAN_STRIDE(%rdi), %rcx
    lea (%rcx,%rcx,2), %rdx
    mov $FAST_ZSTD_HUFFMAN_SHIFT, %ebp
    mov FAST_ZSTD_HUFFMAN_BITS(%rdi), %rdi
    .p2align 5
1:
    HUFFMAN_ROUND(0)
    HUFFMAN_ROUND(1)
    HUFFMAN_ROUND(2)
    HUFFMAN_ROUND(3)
    HUFFMAN_ROUND(4)
    HUFFMAN_REFILL(%rdi, 0(%rsp))
    HUFFMAN_REFILL(%r9, 8(%rsp))
    HUFFMAN_REFILL(%r11, 16(%rsp))
    HUFFMAN_REFILL(%r12, 24(%rsp))
    HUFFMAN_REFILL(%r8, 32(%rsp))
    HUFFMAN_REFILL(%r10, 40(%rsp))
    HUFFMAN_REFILL(%r14, 48(%rsp))
    HUFFMAN_REFILL(%r15, 56(%rsp))
    add $5, %rbx
    cmp 64(%rsp), %rbx
    jb 1b
    mov 72(%rsp), %rax
    mov %rbx, FAST_ZSTD_HUFFMAN_LOW(%rax)
    mov %rdi, FAST_ZSTD_HUFFMAN_BITS(%rax)
    mov %r9, FAST_ZSTD_HUFFMAN_BITS+8(%rax)
    mov %r11, FAST_ZSTD_HUFFMAN_BITS+16(%rax)
    mov %r12, FAST_ZSTD_HUFFMAN_BITS+24(%rax)
    mov %r8, FAST_ZSTD_HUFFMAN_BITS+32(%rax)
    mov %r10, FAST_ZSTD_HUFFMAN_BITS+40(%rax)
    mov %r14, FAST_ZSTD_HUFFMAN_BITS+48(%rax)
    mov %r15, FAST_ZSTD_HUFFMAN_BITS+56(%rax)
    mov 0(%rsp), %rdi
    mov %rdi, FAST_ZSTD_HUFFMAN_POINTERS(%rax)
    mov 8(%rsp), %rdi
    mov %rdi, FAST_ZSTD_HUFFMAN_POINTERS+8(%rax)
    mov 16(%rsp), %rdi
    mov %rdi, FAST_ZSTD_HUFFMAN_POINTERS+16(%rax)
    mov 24(%rsp), %rdi
    mov %rdi, FAST_ZSTD_HUFFMAN_POINTERS+24(%rax)
    mov 32(%rsp), %rdi
    mov %rdi, FAST_ZSTD_HUFFMAN_POINTERS+32(%rax)
    mov 40(%rsp), %rdi
    mov %rdi, FAST_ZSTD_HUFFMAN_POINTERS+40(%rax)
    mov 48(%rsp), %rdi
    mov %rdi, FAST_ZSTD_HUFFMAN_POINTERS+48(%rax)
    mov 56(%rsp), %rdi
    mov %rdi, FAST_ZSTD_HUFFMAN_POINTERS+56(%rax)
    FAST_ZSTD_EPILOGUE 80
FAST_ZSTD_END_FUNCTION FastZstdDecodeEightHuffmanStreams

    .section .note.GNU-stack, "", @progbits
