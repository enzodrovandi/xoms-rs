"""Reference adapter pattern showing how a host app isolates pyxoms behind a Protocol."""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol

import pyxoms


@dataclass(frozen=True, slots=True)
class HostTopOfBook:
    """Host-owned immutable market snapshot decoupled from pyxoms types."""

    symbol: str
    settlement: str | None
    bid_price: Decimal | None
    offer_price: Decimal | None
    last_price: Decimal | None


class MarketDataGateway(Protocol):
    """Port owned by the host trading/analytics application."""

    def backend_version(self) -> str: ...

    def supports_order_routing(self) -> bool: ...

    def ingest_synthetic_frame(self, payload: str) -> HostTopOfBook: ...

    def byma_top_of_book(self, ticker: str) -> dict[str, HostTopOfBook]: ...


class PyxomsGatewayAdapter:
    """Thin adapter translating pyxoms primitives into host-owned abstractions."""

    def __init__(self, config: pyxoms.XomsConfig) -> None:
        self._client = pyxoms.MarketDataClient(
            config,
            ws_config=pyxoms.WsConfig(max_symbols_per_batch=50),
            retry_policy=pyxoms.RetryPolicy(max_retries=2),
        )
        self._conflator = pyxoms.Conflator()

    def backend_version(self) -> str:
        return pyxoms.core_version()

    def supports_order_routing(self) -> bool:
        return pyxoms.order_routing_enabled()

    @property
    def client(self) -> pyxoms.MarketDataClient:
        """Exposes the configured async client for host lifecycle orchestration."""
        return self._client

    def ingest_synthetic_frame(self, payload: str) -> HostTopOfBook:
        quote = self._conflator.ingest_json(payload)
        return _to_host_quote(quote)

    def byma_top_of_book(self, ticker: str) -> dict[str, HostTopOfBook]:
        slots = self._conflator.byma_settlements(ticker)
        out: dict[str, HostTopOfBook] = {}
        for label, quote in (("CI", slots.ci), ("24hs", slots.t24h), ("48hs", slots.t48h)):
            if quote is not None:
                out[label] = _to_host_quote(quote)
        return out


def _to_host_quote(quote: pyxoms.ConflatedQuote) -> HostTopOfBook:
    # For high-throughput hot paths, prefer keeping state in MarketDataStream / Conflator and
    # querying on demand (or constructing lightweight dataclasses) instead of running heavy runtime
    # validators per tick; persist InstrumentCatalog snapshots via catalog.to_json() / parse_json().
    return HostTopOfBook(
        symbol=quote.instrument.symbol,
        settlement=quote.settlement,
        bid_price=quote.best_bid.price if quote.best_bid is not None else None,
        offer_price=quote.best_offer.price if quote.best_offer is not None else None,
        last_price=quote.last.price if quote.last is not None else None,
    )


def main() -> None:
    cfg = pyxoms.XomsConfig(
        "REMARKET",
        "https://api.remarkets.example.test",
        "wss://api.remarkets.example.test/",
        pyxoms.Credentials("synth-adapter-user", "synth-adapter-pass!"),
    )
    gateway: MarketDataGateway = PyxomsGatewayAdapter(cfg)
    assert gateway.backend_version() == "0.2.0"
    assert gateway.supports_order_routing() is False

    frame_ci = json.dumps(
        {
            "type": "Md",
            "timestamp": 1_700_000_000,
            "instrumentId": {"symbol": "MERV - XMEV - SYNA - CI", "marketId": "ROFX"},
            "marketData": {
                "BI": [{"price": "500.25", "size": "10"}],
                "OF": [{"price": "501.00", "size": "5"}],
            },
        }
    )
    frame_24h = json.dumps(
        {
            "type": "Md",
            "timestamp": 1_700_000_001,
            "instrumentId": {"symbol": "MERV - XMEV - SYNA - 24hs", "marketId": "ROFX"},
            "marketData": {
                "BI": [{"price": "502.50", "size": "8"}],
            },
        }
    )
    top_ci = gateway.ingest_synthetic_frame(frame_ci)
    gateway.ingest_synthetic_frame(frame_24h)
    assert top_ci.bid_price == Decimal("500.25")
    byma = gateway.byma_top_of_book("SYNA")
    assert set(byma.keys()) == {"CI", "24hs"}
    assert byma["CI"].bid_price == Decimal("500.25")
    assert byma["24hs"].bid_price == Decimal("502.50")


if __name__ == "__main__":
    main()
