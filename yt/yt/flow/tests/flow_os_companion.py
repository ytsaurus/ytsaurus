"""Optional companion bindings for standalone Flow tests."""

from importlib.machinery import PathFinder
from importlib.util import find_spec
from pathlib import Path

import pytest

from yt.yt.flow.library.python import companion


def require_bindings(*bindings):
    # Check presence without importing the wrapper. A broken extension must still fail its import.
    for binding in bindings:
        name = "_flow_companion_" + binding
        package = Path(companion.__file__).parent / binding
        if find_spec(name) is None and PathFinder.find_spec(name, [str(package)]) is None:
            pytest.skip(f"Standalone Flow tests require {name}", allow_module_level=True)
