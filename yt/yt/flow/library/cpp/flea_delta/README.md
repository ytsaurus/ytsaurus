# FleaDelta

FleaDelta stores an update as a binary patch against one base. Always apply
the patch to that base, even after several updates. The codec preserves the
exact bytes of Protobuf, binary YSON and other inputs. It has no training
step or persistent state.

## Encoding and decoding

```cpp
#include <yt/yt/flow/library/cpp/flea_delta/codec.h>

using namespace NYT::NFleaDelta;

auto patch = ComputePatch(base, value);
auto restored = ApplyPatch(base, patch, maxDecodedSize);
```

- `Fast` (default) prioritizes CPU time. It finds byte edits and uses short
  codes for repeated commands and values. It detects parallel arrays of
  fixed-width values indexed by a packed key vector, and runs or regular
  strides of 32-bit changes. Neither requires a descriptor. A descriptor can
  also identify shifts shared by packed arrays with other layouts. For values of
  at least 12 KiB, Fast can use Dense blocks to copy matches from either the
  base or the already decoded part of the value.
- `Compact` prioritizes size. It considers the wire structure even without a
  descriptor, reuses edit positions across columns and range-codes changes
  to numbers, fields and byte strings. It can cost more CPU in both directions.

Both modes can encode a single word change or a repeated column update
directly. A literal frame bounds the patch size at the value size plus
10 bytes. The decoder reads the representation from the patch. It never
needs the encoder settings.

```cpp
TEncoderOptions options{
    .Mode = EEncoderMode::Compact,
    .Descriptor = message.GetDescriptor(),
};
auto patch = ComputePatch(base, value, options);
```

Pass a descriptor for the serialized value itself, not the row containing
it. This optional hint is borrowed for the call. It helps distinguish
nested messages and packed numbers from opaque bytes. The descriptor can
lag behind the writer of the data. The encoder records the interpretation
in the patch and falls back to byte edits when the structure cannot be
used. Neither side parses and reserializes the value to compute the delta.
Unknown fields, duplicate tags and physical field order survive unchanged.
`MaxMatchProbes` limits the hash chain search to 1–256 probes (default 32).

`ComputePatch` returns `std::nullopt` exactly when the inputs are equal.
An absent patch returns the base. A present empty string is invalid.
Changing a nonempty base to an empty value produces a nonempty patch.

`ComputePatchToBuffer(base, value, &patch, options)` and
`ApplyPatchToBuffer(base, patchView, &result, maxDecodedSize)` accept
`TBuffer` destinations separate from the inputs. Equal inputs clear the
patch buffer. Pass `std::nullopt` to the decoder in that case. Decoding
replaces the destination only on success.

## Frame and validation

The experimental layout replaces earlier development snapshots. They are
incompatible even if their version byte is the same. Do not mix them.

| Part | Size | Meaning |
|---|---:|---|
| Version | 1 byte | `0x01` |
| Marker | 1 byte | Highest set bit selects the representation. Lower bits carry payload. |
| Payload | Variable | Remaining bytes of that representation |
| Checksum | 8 bytes | Little-endian checksum over the base and frame, including version and marker |

| Marker bit | Representation |
|---|---|
| `0x00` | Literal value |
| `0x01` | Parallel array edits, a series of word changes or Dense blocks |
| `0x02` | Repeated-byte insertion |
| `0x04` | Quick byte edits with repeated commands and values |
| `0x08` | Single word delta |
| `0x10` | Broadcast update |
| `0x20` | Range-coded byte edits |
| `0x40` | Row update |
| `0x80` | Range-coded fields and arrays |

A structured payload starts with one command byte. Values 0x80–0xa3 encode
the initial skip and array operation. For two 32-bit columns, a zero bit
selects a single row update with unchanged keys. The row index and both
word edits follow. A one bit selects the general edit list. The escape byte
0xff introduces a count and a bit stream of word changes.

The escape byte 0xfe introduces the decoded size followed by Dense blocks.
Each block stores the command count, literal byte count and extra-bit stream
size in bytes. Four streams encode literal gaps, copy lengths, copy offsets
and literal bytes. The extra bits follow these streams. The decoder checks
command counts, offsets, lengths and padding.

All representations use `XXH3_64bits_withSeed(frame, seed)`. The seed is
`XXH3_64bits(base) XOR 0x466c656144656c74`, which identifies this layout.
Here the frame excludes the checksum itself. These checks detect accidental
corruption and mismatched bases. They do not authenticate data.

The base and the decoded value are limited to 64 MiB each. A caller may
lower the decoded size limit, including for an absent patch. The decoder
checks length, version and checksum before interpreting commands. It checks
bounds while producing the output and throws `TErrorException` on invalid
frames or exceeded limits.

See the [benchmark](../../../yandex/benchmarks/flea_delta/README.md)
for reproducible size and CPU measurements with and without a descriptor.
