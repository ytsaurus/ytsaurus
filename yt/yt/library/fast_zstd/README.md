# FastZstd

FastZstd interleaves sequence decoding across two blocks and can decode eight Huffman literal streams together. It applies the sequences in block order so matches can copy earlier output. The AVX2 and assembly fast paths use fixed-width copies, so the output buffer must include `OutputPadding` writable bytes after the decoded data.

## Calling the decoder

- Call `IsSupported()` before creating a decoder. It checks the build platform and CPU instruction sets.
- Reuse a decoder across sequential calls from one thread at a time.
- Supply complete frames with the uncompressed size in each frame header. Dictionary frames and inputs that exceed the compressed-input, window, or table limits can be rejected.
- Use libzstd if FastZstd is unavailable, rejects the input, or checksum validation is required.
