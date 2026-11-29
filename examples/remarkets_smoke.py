"""Manual opt-in reMarkets smoke check using local .env credentials (never run in CI)."""

from __future__ import annotations

import asyncio
import os
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pyxoms


def _load_dotenv_defaults(path: Path) -> None:
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        if "=" not in line:
            continue
        raw_key, raw_val = line.split("=", 1)
        key = raw_key.strip()
        if not key.startswith("XOMS_"):
            continue
        val = raw_val.strip()
        if len(val) >= 2 and ((val[0] == val[-1] == '"') or (val[0] == val[-1] == "'")):
            val = val[1:-1]
        if key not in os.environ or not os.environ[key].strip():
            os.environ[key] = val


def _select_symbols(catalog: pyxoms.InstrumentCatalog) -> list[str]:
    explicit = os.environ.get("XOMS_SMOKE_SYMBOLS", "").strip()
    if explicit:
        picked = [item.strip() for item in explicit.split(",") if item.strip()]
        if picked:
            return picked[:3]
    return catalog.symbols()[:3]


def _verify_quote_invariants(quote: pyxoms.ConflatedQuote) -> None:
    assert isinstance(quote.timestamp, datetime)
    assert quote.timestamp.tzinfo is not None
    if quote.best_bid is not None:
        assert isinstance(quote.best_bid.price, Decimal)
    if quote.best_offer is not None:
        assert isinstance(quote.best_offer.price, Decimal)
    if quote.last is not None:
        assert isinstance(quote.last.price, Decimal)


async def run_smoke() -> None:
    dotenv_path = Path(os.environ.get("XOMS_DOTENV_PATH", ".env"))
    _load_dotenv_defaults(dotenv_path)

    config = pyxoms.XomsConfig.from_env()
    if not config.is_remarket:
        raise RuntimeError(
            f"Refusing live environment {config.env!r}; set XOMS_ENV=REMARKET for smoke checks."
        )

    ws_cfg = pyxoms.WsConfig(max_reconnect_attempts=2)
    client = pyxoms.MarketDataClient(config, ws_config=ws_cfg)

    catalog = await client.fetch_catalog()
    if catalog.is_empty:
        raise RuntimeError("reMarkets REST catalog returned zero instruments.")

    for inst in catalog.instruments()[:10]:
        for field_val in (inst.min_price_increment, inst.tick_size, inst.contract_multiplier):
            if field_val is not None:
                assert isinstance(field_val, Decimal)

    selected = _select_symbols(catalog)
    if not selected:
        raise RuntimeError("No symbols available for WebSocket smoke subscription.")

    print(f"[pyxoms-smoke:rest] env={config.env} catalog_count={len(catalog)}")

    async with client.stream(symbols=selected) as stream:
        batch = await stream.wait_dirty(timeout_ms=10_000)
        for quote in batch:
            _verify_quote_invariants(quote)
        stats = stream.stats()
        snapshot_len = len(stream.snapshot())

    print(
        "[pyxoms-smoke:ws] "
        f"state={stats.state} connections={stats.connections_established} "
        f"md_frames={stats.md_frames_processed} pruned={stats.products_pruned} "
        f"conflated={snapshot_len}"
    )


def main() -> None:
    asyncio.run(run_smoke())


if __name__ == "__main__":
    main()
