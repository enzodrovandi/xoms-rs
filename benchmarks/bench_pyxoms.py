"""Offline synthetic latency and throughput benchmarks for pyxoms."""

from __future__ import annotations

import asyncio
import json
import time

from pyxoms import Conflator, DeliveryMode, MarketDataEntry
from pyxoms._pyxoms import _testing


def _build_synthetic_frames(count: int, symbols: int) -> list[str]:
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


def bench_conflator_batch(batch_size: int = 500, iterations: int = 40) -> None:
    frames = _build_synthetic_frames(batch_size, symbols=50)
    conflator = Conflator()

    # Warm-up
    conflator.ingest_json_batch(frames)
    conflator.drain_dirty()

    latencies_us: list[float] = []
    total_start = time.perf_counter_ns()
    for _ in range(iterations):
        t0 = time.perf_counter_ns()
        conflator.ingest_json_batch(frames)
        conflator.drain_dirty()
        t1 = time.perf_counter_ns()
        latencies_us.append((t1 - t0) / 1_000.0)
    total_s = (time.perf_counter_ns() - total_start) / 1e9

    latencies_us.sort()
    total_msgs = batch_size * iterations
    throughput = total_msgs / total_s
    print(
        f"[Conflator.ingest_json_batch x{iterations} ({batch_size} frames/batch)] "
        f"throughput={throughput:,.0f} msg/s | "
        f"p50={_percentile(latencies_us, 50):.1f} us | "
        f"p95={_percentile(latencies_us, 95):.1f} us | "
        f"p99={_percentile(latencies_us, 99):.1f} us"
    )


async def bench_async_stream_burst(total_frames: int = 10_000, symbols: int = 50) -> None:
    frames = _build_synthetic_frames(total_frames, symbols=symbols)
    hold_gate = _testing.SyntheticGate()
    stream = _testing.create_synthetic_stream(
        frames,
        symbols=[f"SYNTH/{i}" for i in range(symbols)],
        hold_open_gate=hold_gate,
    )

    loop_ticks = 0
    stop_ticker = False

    async def ticker() -> None:
        nonlocal loop_ticks
        while not stop_ticker:
            loop_ticks += 1
            await asyncio.sleep(0)

    t0 = time.perf_counter_ns()
    async with stream:
        ticker_task = asyncio.create_task(ticker())
        drained_batches = 0
        while stream.stats().md_frames_processed < total_frames:
            batch = await stream.wait_dirty(timeout_ms=2_000)
            if batch:
                drained_batches += 1
            else:
                break
        # Drain any tail batch once md_frames_processed reaches total_frames
        _ = stream.drain_dirty()
        stop_ticker = True
        await ticker_task
        hold_gate.release()
    elapsed_s = (time.perf_counter_ns() - t0) / 1e9

    stats = stream.stats()
    throughput = stats.md_frames_processed / elapsed_s
    print(
        f"[MarketDataStream burst ({total_frames} frames, {symbols} symbols)] "
        f"elapsed={elapsed_s * 1_000:.2f} ms | "
        f"throughput={throughput:,.0f} msg/s | "
        f"drained_batches={drained_batches} | "
        f"final_quotes={len(stream.snapshot())} | "
        f"concurrent_loop_ticks={loop_ticks}"
    )


async def bench_journal_stream_burst(
    total_frames: int = 10_000, symbols: int = 50, max_entries: int = 1024
) -> None:
    frames = _build_synthetic_frames(total_frames, symbols=symbols)
    hold_gate = _testing.SyntheticGate()
    stream = _testing.create_synthetic_stream(
        frames,
        symbols=[f"SYNTH/{i}" for i in range(symbols)],
        hold_open_gate=hold_gate,
        # Headroom for SessionBoundary entries so the burst measures throughput, not overflow.
        delivery=DeliveryMode.journal(total_frames + 16),
    )

    t0 = time.perf_counter_ns()
    received = 0
    batches = 0
    async with stream:
        while received < total_frames:
            batch = await stream.wait_journal(timeout_ms=2_000, max_entries=max_entries)
            if not batch:
                break
            batches += 1
            received += sum(1 for entry in batch if isinstance(entry, MarketDataEntry))
        high_watermark = stream.journal_high_watermark
        hold_gate.release()
    elapsed_s = (time.perf_counter_ns() - t0) / 1e9

    print(
        f"[Journal burst ({total_frames} frames, {symbols} symbols, max_entries={max_entries})] "
        f"elapsed={elapsed_s * 1_000:.2f} ms | "
        f"throughput={received / elapsed_s:,.0f} msg/s | "
        f"received={received} | batches={batches} | "
        f"high_watermark={high_watermark}"
    )


def main() -> None:
    bench_conflator_batch()
    asyncio.run(bench_async_stream_burst())
    for max_entries in (64, 1024):
        asyncio.run(bench_journal_stream_burst(max_entries=max_entries))


if __name__ == "__main__":
    main()
