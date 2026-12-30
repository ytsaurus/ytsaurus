from yt.yt.flow.library.cpp.flea_delta.unittests.proto.current_pb2 import TProfile
from yt.yt.flow.library.python import flea

from google.protobuf.api_pb2 import Api

import pytest


@pytest.mark.parametrize("mode", ["fast", "compact"])
@pytest.mark.parametrize(
    "base, value",
    [
        (b"", b"\x00\xff"),
        (b"\x00\xff", b""),
        (bytes(range(256)) * 8, bytes(range(256)) * 4 + b"\x00\xff" + bytes(range(256)) * 4),
    ],
    ids=["from_empty", "to_empty", "binary_edit"],
)
def test_round_trip(base, value, mode):
    patch = flea.compute_patch(base, value, mode=mode)
    assert isinstance(patch, bytes) and patch
    result = flea.apply_patch(base, patch, max_decoded_size=len(value))
    assert isinstance(result, bytes)
    assert result == value


@pytest.mark.parametrize("base", [b"", b"\x00\xff"], ids=["empty", "binary"])
def test_absent_and_empty_patch(base):
    assert flea.compute_patch(base, base) is None
    assert flea.apply_patch(base, None) == base
    with pytest.raises(ValueError):
        flea.apply_patch(base, b"")


def test_cpp_frames():
    # Version-one frames from TFleaDeltaTest.VersionOneFrames.
    base = b"abcdefghijklmnopqrstuvwxyz"
    for frame in ("010583724b3900a88e4921bfa6bd83", "0133e3ef82b71e2823765c38e312"):
        assert flea.apply_patch(base, bytes.fromhex(frame)) == b"abcdeZghijklmnopqrstuvwx"


def test_protobuf_descriptor():
    profile = TProfile()
    for i in range(16):
        part = profile.parts.add()
        part.rows.add(key=i)
        part.offsets.extend(range(i * 100, i * 100 + 32))
        part.addresses.extend(range(i * 1000, i * 1000 + 32))
    base = profile.SerializeToString()
    for part in profile.parts:
        part.offsets.pop()
        part.addresses.pop()
    value = profile.SerializeToString()

    patch = flea.compute_patch(base, value, descriptor=TProfile.DESCRIPTOR)
    assert len(patch) < len(flea.compute_patch(base, value))
    assert flea.apply_patch(base, patch) == value


def test_descriptor_with_imports():
    base = Api(name="first").SerializeToString()
    value = Api(name="second").SerializeToString()
    patch = flea.compute_patch(base, value, descriptor=Api.DESCRIPTOR, mode="compact")
    assert flea.apply_patch(base, patch) == value


def test_invalid_patch():
    patch = flea.compute_patch(b"abc", b"aXc")
    with pytest.raises(ValueError, match="checksum"):
        flea.apply_patch(b"abd", patch)
    with pytest.raises(ValueError, match="checksum"):
        flea.apply_patch(b"abc", patch[:-1] + bytes([patch[-1] ^ 1]))


def test_decoded_size_limit():
    base = b"abc"
    for value in (base, b"a" * 100 + base):
        patch = flea.compute_patch(base, value)
        assert flea.apply_patch(base, patch, max_decoded_size=len(value)) == value
        with pytest.raises(ValueError):
            flea.apply_patch(base, patch, max_decoded_size=len(value) - 1)
    with pytest.raises(ValueError):
        flea.apply_patch(base, None, max_decoded_size=-1)


def test_encoder_options():
    base = b"abcdefghijklmnopqrstuvwxabcd....."
    value = b"00abcdefghijklmnopqrstuvwx"
    default = flea.compute_patch(base, value)
    assert default == flea.compute_patch(base, value, mode="fast", max_match_probes=32)
    shallow = flea.compute_patch(base, value, max_match_probes=1)
    deep = flea.compute_patch(base, value, max_match_probes=256)
    assert len(deep) < len(shallow)
    with pytest.raises(ValueError):
        flea.compute_patch(base, value, mode="unknown")
    for probes in (0, 257):
        with pytest.raises(ValueError):
            flea.compute_patch(base, value, max_match_probes=probes)


def test_invalid_argument_types():
    with pytest.raises(TypeError):
        flea.compute_patch(b"base", b"value", descriptor=TProfile)
    with pytest.raises(TypeError):
        flea.compute_patch(b"base", b"value", max_match_probes=1.5)
    with pytest.raises(TypeError):
        flea.apply_patch(b"base", None, max_decoded_size=4.5)
    with pytest.raises(TypeError):
        flea.compute_patch("base", b"value")
    with pytest.raises(TypeError):
        flea.compute_patch(b"base", None)
    with pytest.raises(TypeError):
        flea.apply_patch(b"base", "patch")
