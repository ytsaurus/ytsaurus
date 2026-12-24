# FleaDelta binary delta codec

The codec treats a protobuf message or binary YSON value as a byte string.
Every patch references the current base directly. Applying a patch to the
result of the previous update would use the wrong source.

## API

```cpp
auto patch = NYT::NFleaDelta::ComputePatch(base, value, {
    .MaxMatchProbes = 32,
});
auto restored = NYT::NFleaDelta::ApplyPatch(base, patch);
```

`ComputePatch` returns `std::nullopt` when the two strings are equal.
Preserve the distinction between an absent cell and a present empty string.
An absent patch returns the base. A present empty string is invalid.

For callers that own a `TBuffer`, `ComputePatchToBuffer(base, value, &patch)`
and `ApplyPatchToBuffer(base, patchView, &result)` write
directly into the supplied buffer. The buffer must be separate from both
inputs. Equal inputs clear the patch buffer. Pass `std::nullopt` to the
decoder in this case.

The search depth limits the number of indexed base positions considered
per word (1 to 256, default 32). It can change the bytes produced by
the encoder. The decoder only needs the patch, the base and the output limit.

## Frame format

| Bytes | Contents |
|---|---|
| 1 | Version (0x01) |
| 2 to decoded size + 2 | Instructions |
| 8 | Little-endian checksum |

The decoder rejects any version other than V1 before parsing instructions.

The checksum is `FarmFingerprint(FarmFingerprint(base), FarmFingerprint(header_and_instructions))`
using the stable 64-bit byte string and two-integer overloads from YT.
It covers all base bytes, even those replaced by the patch. It detects
accidental corruption with a small collision risk. It provides no
authentication or protection against replay of another valid patch for
the same base. An absent cell carries no checksum.

Base and decoded value are limited to 64 MiB each. To lower the output
limit, pass `maxDecodedSize` as the last argument to either decoder.
The limit applies even when the patch is absent. The decoder checks the
frame size and checksum, then parses the entire instruction stream to
verify lengths, copy ranges and output size before allocating the result.
Invalid input raises `TErrorException`. Any outer compression layer must
enforce its own size bound before decompressing the frame.

## Instructions

Both cursors start at zero. Read a tag
`2 * keep + block` and copy the next `keep` bytes of the base. A zero
low bit replaces one base byte with the next patch byte. Repeat until
the patch ends (copy the remaining base) or the low bit is set (switch
to blocks for the rest of the patch). At least one block must follow the switch.

Each block starts with a byte `kklllmmm`, most significant bit first.
A zero byte replaces the entire remaining tail with the rest of the patch.
An empty tail is legal only when the base cursor is strictly before the
end of the base. Other tokens with `k = 0` are invalid.
For nonzero `k`, read the literal length `l` and match length `m + 4`. For each
three-bit field equal to seven, add one extension integer to that length,
in field order. Next read the address if required, then the literal bytes.

Append the literals and advance the base cursor by their length. This
predicts the source position for a match, which may be outside the base.

| k | Address | Match source |
|---|---|---|
| 1 | None | Predicted position in the base |
| 2 | Zigzag-encoded signed offset | Predicted position plus the offset in the base |
| 3 | Backward distance minus one | Bytes already written to the output, allowing overlap |

After a base match, move the base cursor to the end of the match. After
an output match, advance the predicted position by the match length.
Stop at the end of the patch without copying any remaining base bytes.

Tags, extensions and addresses use the shortest little-endian base-128
encoding. The encoder can always write a single literal tail for two
bytes of overhead. The decoder enforces this bound.
