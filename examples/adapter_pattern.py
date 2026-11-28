"""Reference adapter pattern showing how a host app isolates pyxoms behind a Protocol."""

from __future__ import annotations

from typing import Protocol

import pyxoms


class MarketDataGateway(Protocol):
    """Port owned by the host trading/analytics application."""

    def backend_version(self) -> str: ...

    def supports_order_routing(self) -> bool: ...


class PyxomsGatewayAdapter:
    """Thin adapter translating pyxoms primitives into host-owned abstractions."""

    def backend_version(self) -> str:
        return pyxoms.core_version()

    def supports_order_routing(self) -> bool:
        return pyxoms.order_routing_enabled()


def main() -> None:
    gateway: MarketDataGateway = PyxomsGatewayAdapter()
    assert gateway.backend_version() == "0.1.0"
    assert gateway.supports_order_routing() is False


if __name__ == "__main__":
    main()
