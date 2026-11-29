"""Apples-to-apples synthetic benchmark: pure Python vs pyxoms (Rust ABI3)."""

from __future__ import annotations

import asyncio
import json
import time
import tracemalloc
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from pyxoms import Conflator, InstrumentCatalog
from pyxoms._pyxoms import _testing


@dataclass(frozen=True, slots=True)
class PureQuoteLevel:
    price: Decimal
    size: Decimal | None


@dataclass(frozen=True, slots=True)
class PureTradePrint:
    price: Decimal
    size: Decimal | None
    date: datetime | None


@dataclass(frozen=True, slots=True)
class PureParsedSymbol:
    raw: str
    kind: str
    byma_ticker: str | None = None
    settlement: str | None = None
    caucion_currency: str | None = None
    caucion_days: int | None = None


@dataclass(frozen=True, slots=True)
class PureInstrument:
    symbol: str
    market_id: str
    parsed: PureParsedSymbol | None
    segment: str | None
    cfi_code: str | None
    currency: str | None
    maturity_date: date | None
    min_price_increment: Decimal | None
    tick_size: Decimal | None
    contract_multiplier: Decimal | None


@dataclass(frozen=True, slots=True)
class PureConflatedQuote:
    symbol: str
    market_id: str
    parsed: PureParsedSymbol | None
    timestamp: datetime
    bids: tuple[PureQuoteLevel, ...]
    offers: tuple[PureQuoteLevel, ...]
    last: PureTradePrint | None
    open: Decimal | None
    close: Decimal | None
    high: Decimal | None
    low: Decimal | None
    update_count: int
    sequence: int


def _parse_symbol_pure(raw: str) -> PureParsedSymbol | None:
    trimmed = raw.strip()
    if not trimmed:
        return None
    parts = [p.strip() for p in trimmed.split(" - ")]
    if parts[0].upper() == "MERV":
        if len(parts) != 4 or parts[1].upper() != "XMEV" or not parts[2]:
            return None
        tail = parts[3].upper()
        if tail in {"CI", "24HS", "48HS"}:
            settlement = "CI" if tail == "CI" else ("24hs" if tail == "24HS" else "48hs")
            return PureParsedSymbol(
                raw=trimmed,
                kind="byma",
                byma_ticker=parts[2],
                settlement=settlement,
            )
        cur = parts[2].upper()
        if cur in {"PESOS", "DOLAR", "DOLARES"} and tail.endswith("D") and tail[:-1].isdigit():
            days = int(tail[:-1])
            if 1 <= days <= 365:
                return PureParsedSymbol(
                    raw=trimmed,
                    kind="byma_caucion",
                    caucion_currency="PESOS" if cur == "PESOS" else "DOLAR",
                    caucion_days=days,
                )
        return None
    kind = "index" if trimmed.upper() in {"DLR/SPOT", "DOLAR/MTR"} else "standard"
    return PureParsedSymbol(raw=trimmed, kind=kind)


def _to_opt_decimal(val: Any) -> Decimal | None:
    if val is None or val == "":
        return None
    if isinstance(val, Decimal):
        return val
    return Decimal(str(val))


def _parse_catalog_pure(payload: str) -> dict[str, PureInstrument]:
    raw_items = json.loads(payload, parse_float=Decimal, parse_int=Decimal)
    by_symbol: dict[str, PureInstrument] = {}
    for item in raw_items:
        inst_id = item.get("instrumentId") or {}
        symbol = (inst_id.get("symbol") or item.get("symbol") or "").strip()
        if not symbol:
            continue
        market_id = (inst_id.get("marketId") or item.get("marketId") or "ROFX").strip()
        seg_raw = item.get("segment")
        segment = (
            seg_raw.get("marketSegmentId")
            if isinstance(seg_raw, dict)
            else (str(seg_raw) if seg_raw else None)
        )
        mat_raw = item.get("maturityDate")
        maturity = date.fromisoformat(mat_raw) if isinstance(mat_raw, str) and mat_raw else None
        by_symbol[symbol] = PureInstrument(
            symbol=symbol,
            market_id=market_id,
            parsed=_parse_symbol_pure(symbol),
            segment=segment,
            cfi_code=item.get("cfiCode"),
            currency=item.get("currency"),
            maturity_date=maturity,
            min_price_increment=_to_opt_decimal(item.get("minPriceIncrement")),
            tick_size=_to_opt_decimal(item.get("tickSize")),
            contract_multiplier=_to_opt_decimal(item.get("contractMultiplier")),
        )
    return by_symbol


def _parse_book_levels(levels: list[dict[str, Any]]) -> tuple[PureQuoteLevel, ...]:
    return tuple(
        PureQuoteLevel(
            price=_to_opt_decimal(lvl["price"]) or Decimal(0),
            size=_to_opt_decimal(lvl.get("size")),
        )
        for lvl in levels
        if lvl is not None
    )


class PurePythonConflator:
    def __init__(self) -> None:
        self._quotes: dict[tuple[str, str], PureConflatedQuote] = {}
        self._dirty: set[tuple[str, str]] = set()
        self._sequence = 0

    def ingest_json(self, payload: str) -> PureConflatedQuote:
        frame = json.loads(payload, parse_float=Decimal, parse_int=Decimal)
        inst = frame["instrumentId"]
        symbol = inst["symbol"]
        market_id = inst.get("marketId", "ROFX")
        ts_raw = float(frame["timestamp"])
        ts = datetime.fromtimestamp(ts_raw, tz=UTC)
        md = frame.get("marketData", {})

        self._sequence += 1
        key = (symbol, market_id)
        prev = self._quotes.get(key)

        has_bids = "BI" in md and md["BI"] is not None
        has_offers = "OF" in md and md["OF"] is not None
        bids = _parse_book_levels(md["BI"]) if has_bids else (prev.bids if prev else ())
        offers = _parse_book_levels(md["OF"]) if has_offers else (prev.offers if prev else ())

        la_raw = md.get("LA")
        if isinstance(la_raw, dict):
            la_date_raw = la_raw.get("date")
            la_date = (
                datetime.fromtimestamp(float(la_date_raw), tz=UTC)
                if la_date_raw is not None
                else None
            )
            last: PureTradePrint | None = PureTradePrint(
                price=_to_opt_decimal(la_raw["price"]) or Decimal(0),
                size=_to_opt_decimal(la_raw.get("size")),
                date=la_date,
            )
        else:
            last = prev.last if prev else None

        quote = PureConflatedQuote(
            symbol=symbol,
            market_id=market_id,
            parsed=prev.parsed if prev else _parse_symbol_pure(symbol),
            timestamp=ts,
            bids=bids,
            offers=offers,
            last=last,
            open=_to_opt_decimal(md.get("OP")) or (prev.open if prev else None),
            close=_to_opt_decimal(md.get("CL")) or (prev.close if prev else None),
            high=_to_opt_decimal(md.get("HI")) or (prev.high if prev else None),
            low=_to_opt_decimal(md.get("LO")) or (prev.low if prev else None),
            update_count=(prev.update_count + 1) if prev else 1,
            sequence=self._sequence,
        )
        self._quotes[key] = quote
        self._dirty.add(key)
        return quote

    def ingest_json_batch(self, payloads: list[str]) -> int:
        for payload in payloads:
            self.ingest_json(payload)
        return len(payloads)

    def drain_dirty(self) -> list[PureConflatedQuote]:
        keys = list(self._dirty)
        self._dirty.clear()
        return [self._quotes[k] for k in keys]

    def __len__(self) -> int:
        return len(self._quotes)


def _build_synthetic_catalog_json(count: int = 1_600) -> str:
    items = []
    for idx in range(count):
        mod = idx % 5
        if mod == 0:
            sym = f"SYNFUT/M{idx:04d}"
        elif mod == 1:
            sym = f"MERV - XMEV - SYN{idx:04d} - 24hs"
        elif mod == 2:
            sym = f"MERV - XMEV - SYN{idx:04d} - CI"
        elif mod == 3:
            sym = f"MERV - XMEV - SYN{idx:04d} - 48hs"
        else:
            slot = idx // 5
            if slot < 320:
                cur = "PESOS" if slot < 160 else "DOLAR"
                sym = f"MERV - XMEV - {cur} - {(slot % 160) + 1}D"
            else:
                sym = f"SYNOPT/P{idx:04d}"
        items.append(
            {
                "instrumentId": {"symbol": sym, "marketId": "ROFX"},
                "segment": {"marketSegmentId": "DDA"},
                "cfiCode": "EXXXXX",
                "currency": "ARS",
                "maturityDate": "2026-12-31",
                "minPriceIncrement": "0.05",
                "tickSize": "0.05",
                "contractMultiplier": "1",
            }
        )
    return json.dumps(items)


def _build_synthetic_frames(count: int, symbols: int = 50) -> list[str]:
    return [
        json.dumps(
            {
                "type": "Md",
                "timestamp": 1_700_000_000 + i,
                "instrumentId": {"symbol": f"SYNTH/{i % symbols}", "marketId": "ROFX"},
                "marketData": {
                    "BI": [{"price": f"{100 + (i % 50)}.25", "size": "10"}],
                    "OF": [{"price": f"{100 + (i % 50)}.75", "size": "5"}],
                    "LA": {"price": f"{100 + (i % 50)}.50", "size": "2"},
                },
            }
        )
        for i in range(count)
    ]


def _percentile(sorted_values: list[float], pct: float) -> float:
    idx = min(
        len(sorted_values) - 1,
        max(0, int(round((pct / 100.0) * (len(sorted_values) - 1)))),
    )
    return sorted_values[idx]


def bench_catalog(iterations: int = 10) -> tuple[float, float]:
    payload = _build_synthetic_catalog_json(1_600)
    # Warm-up
    _ = _parse_catalog_pure(payload)
    _ = InstrumentCatalog.parse_json(payload)

    pure_ms: list[float] = []
    rust_ms: list[float] = []
    for _ in range(iterations):
        t0 = time.perf_counter_ns()
        pure_cat = _parse_catalog_pure(payload)
        t1 = time.perf_counter_ns()
        rust_cat = InstrumentCatalog.parse_json(payload)
        t2 = time.perf_counter_ns()
        assert len(pure_cat) == len(rust_cat) == 1_600
        pure_ms.append((t1 - t0) / 1e6)
        rust_ms.append((t2 - t1) / 1e6)

    pure_ms.sort()
    rust_ms.sort()
    pure_med = _percentile(pure_ms, 50)
    rust_med = _percentile(rust_ms, 50)
    print(
        f"[1. Catalog parse (1,600 instruments x{iterations})]\n"
        f"  Pure Python : median={pure_med:.2f} ms | p95={_percentile(pure_ms, 95):.2f} ms\n"
        f"  pyxoms Rust : median={rust_med:.2f} ms | p95={_percentile(rust_ms, 95):.2f} ms\n"
        f"  Speedup     : {pure_med / rust_med:.1f}x faster"
    )
    return pure_med, rust_med


def bench_batch_conflation(batch_size: int = 500, iterations: int = 40) -> tuple[float, float]:
    frames = _build_synthetic_frames(batch_size, symbols=50)
    pure = PurePythonConflator()
    rust = Conflator()

    pure.ingest_json_batch(frames)
    pure.drain_dirty()
    rust.ingest_json_batch(frames)
    rust.drain_dirty()

    pure_us: list[float] = []
    rust_us: list[float] = []
    for _ in range(iterations):
        t0 = time.perf_counter_ns()
        pure.ingest_json_batch(frames)
        pure.drain_dirty()
        t1 = time.perf_counter_ns()
        rust.ingest_json_batch(frames)
        rust.drain_dirty()
        t2 = time.perf_counter_ns()
        pure_us.append((t1 - t0) / 1_000.0)
        rust_us.append((t2 - t1) / 1_000.0)

    total_msgs = batch_size * iterations
    pure_tp = total_msgs / (sum(pure_us) / 1e6)
    rust_tp = total_msgs / (sum(rust_us) / 1e6)
    pure_us.sort()
    rust_us.sort()
    print(
        f"[2. Batch parse+conflate ({batch_size} frames x{iterations} = {total_msgs:,} msgs)]\n"
        f"  Pure Python : {pure_tp:,.0f} msg/s | p50={_percentile(pure_us, 50):.1f} us | "
        f"p95={_percentile(pure_us, 95):.1f} us | p99={_percentile(pure_us, 99):.1f} us\n"
        f"  pyxoms Rust : {rust_tp:,.0f} msg/s | p50={_percentile(rust_us, 50):.1f} us | "
        f"p95={_percentile(rust_us, 95):.1f} us | p99={_percentile(rust_us, 99):.1f} us\n"
        f"  Speedup     : {rust_tp / pure_tp:.1f}x throughput"
    )
    return pure_tp, rust_tp


async def _run_pure_async_burst(frames: list[str]) -> tuple[float, float, int, float, float]:
    conflator = PurePythonConflator()
    tick_gaps_us: list[float] = []
    stop = False

    async def app_heartbeat() -> None:
        prev = time.perf_counter_ns()
        while not stop:
            await asyncio.sleep(0)
            now = time.perf_counter_ns()
            tick_gaps_us.append((now - prev) / 1_000.0)
            prev = now

    t0 = time.perf_counter_ns()
    hb_task = asyncio.create_task(app_heartbeat())
    for idx, frame in enumerate(frames, start=1):
        conflator.ingest_json(frame)
        if idx % 20 == 0:
            _ = conflator.drain_dirty()
            await asyncio.sleep(0)
    _ = conflator.drain_dirty()
    stop = True
    await hb_task
    elapsed_ms = (time.perf_counter_ns() - t0) / 1e6

    assert len(conflator) == 50
    tick_gaps_us.sort()
    tp = len(frames) / (elapsed_ms / 1_000.0)
    p99 = _percentile(tick_gaps_us, 99) if tick_gaps_us else 0.0
    max_stall_ms = (tick_gaps_us[-1] / 1_000.0) if tick_gaps_us else 0.0
    return elapsed_ms, tp, len(tick_gaps_us), p99, max_stall_ms


async def _run_pyxoms_async_burst(frames: list[str]) -> tuple[float, float, int, float, float]:
    wait_gate = _testing.SyntheticGate()
    hold_gate = _testing.SyntheticGate()
    stream = _testing.create_synthetic_stream(
        frames,
        symbols=[f"SYNTH/{i}" for i in range(50)],
        wait_gate_before_frames=wait_gate,
        hold_open_gate=hold_gate,
    )
    tick_gaps_us: list[float] = []
    stop = False

    async def app_heartbeat() -> None:
        prev = time.perf_counter_ns()
        while not stop:
            await asyncio.sleep(0)
            now = time.perf_counter_ns()
            tick_gaps_us.append((now - prev) / 1_000.0)
            prev = now

    async with stream:
        hb_task = asyncio.create_task(app_heartbeat())
        await asyncio.sleep(0)
        tick_gaps_us.clear()
        t0 = time.perf_counter_ns()
        wait_gate.release()
        while stream.stats().md_frames_processed < len(frames):
            batch = await stream.wait_dirty(timeout_ms=2_000)
            if not batch:
                break
            await asyncio.sleep(0)
        _ = stream.drain_dirty()
        stop = True
        await hb_task
        elapsed_ms = (time.perf_counter_ns() - t0) / 1e6
        hold_gate.release()

    assert len(stream.snapshot()) == 50
    tick_gaps_us.sort()
    tp = len(frames) / (elapsed_ms / 1_000.0)
    p99 = _percentile(tick_gaps_us, 99) if tick_gaps_us else 0.0
    max_stall_ms = (tick_gaps_us[-1] / 1_000.0) if tick_gaps_us else 0.0
    return elapsed_ms, tp, len(tick_gaps_us), p99, max_stall_ms


def bench_async_jitter(total_frames: int = 10_000) -> tuple[float, float]:
    frames = _build_synthetic_frames(total_frames, symbols=50)
    p_ms, p_tp, p_ticks, p_p99, p_max = asyncio.run(_run_pure_async_burst(frames))
    r_ms, r_tp, r_ticks, r_p99, r_max = asyncio.run(_run_pyxoms_async_burst(frames))
    print(
        f"[3. Async asyncio burst & loop jitter ({total_frames:,} frames, 50 symbols)]\n"
        f"  Pure Python : {p_ms:.2f} ms ({p_tp:,.0f} msg/s) | app_ticks={p_ticks:,} | "
        f"loop_p99={p_p99:.1f} us | max_stall={p_max:.2f} ms\n"
        f"  pyxoms Rust : {r_ms:.2f} ms ({r_tp:,.0f} msg/s) | app_ticks={r_ticks:,} | "
        f"loop_p99={r_p99:.1f} us | max_stall={r_max:.2f} ms\n"
        f"  Speedup     : {r_tp / p_tp:.1f}x end-to-end throughput"
    )
    return p_tp, r_tp


def bench_python_heap(total_frames: int = 10_000) -> tuple[float, float]:
    frames = _build_synthetic_frames(total_frames, symbols=50)

    tracemalloc.start()
    pure = PurePythonConflator()
    pure.ingest_json_batch(frames)
    pure_dirty = pure.drain_dirty()
    _, pure_peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert len(pure_dirty) == 50

    tracemalloc.start()
    rust = Conflator()
    rust.ingest_json_batch(frames)
    rust_dirty = rust.drain_dirty()
    _, rust_peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert len(rust_dirty) == 50

    pure_kib = pure_peak_bytes / 1024.0
    rust_kib = rust_peak_bytes / 1024.0
    print(
        f"[4. Python-heap allocation peak via tracemalloc ({total_frames:,} frames -> 50 quotes)]\n"
        f"  Pure Python : {pure_kib:.1f} KiB\n"
        f"  pyxoms Rust : {rust_kib:.1f} KiB (Python heap only; native state lives in Rust)\n"
        f"  Heap ratio  : {pure_kib / max(rust_kib, 0.1):.1f}x less Python-GC pressure"
    )
    return pure_kib, rust_kib


def main() -> None:
    print("=== Pure Python vs pyxoms (Rust ABI3) — 100% Synthetic Comparison ===")
    cat_p, cat_r = bench_catalog()
    bat_p, bat_r = bench_batch_conflation()
    asy_p, asy_r = bench_async_jitter()
    mem_p, mem_r = bench_python_heap()
    print(
        "=== Summary ===\n"
        f"  Catalog parse : {cat_p / cat_r:.1f}x faster ({cat_p:.2f} ms -> {cat_r:.2f} ms)\n"
        f"  Batch ingest  : {bat_r / bat_p:.1f}x throughput ({bat_p:,.0f} -> {bat_r:,.0f} msg/s)\n"
        f"  Async burst   : {asy_r / asy_p:.1f}x throughput ({asy_p:,.0f} -> {asy_r:,.0f} msg/s)\n"
        f"  Python heap   : {mem_p / max(mem_r, 0.1):.1f}x smaller peak "
        f"({mem_p:.1f} -> {mem_r:.1f} KiB)"
    )


if __name__ == "__main__":
    main()
