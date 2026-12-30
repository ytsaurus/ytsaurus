"""Native companion host using the existing YT PyCXX bindings mechanism."""

try:
    import _flow_companion_native as _native
except ImportError:
    from . import _flow_companion_native as _native

Server = _native.Server

__all__ = ["Server"]
