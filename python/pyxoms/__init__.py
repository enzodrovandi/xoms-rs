"""Unofficial Rust-backed market data client compatible with Primary API / xOMS."""

from pyxoms._pyxoms import core_version, order_routing_enabled

__version__: str = core_version()

__all__ = [
    "__version__",
    "core_version",
    "order_routing_enabled",
]
