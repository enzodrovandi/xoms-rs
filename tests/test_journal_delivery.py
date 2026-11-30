"""Stage 5: opt-in journal delivery mode (ADR 0003) through the public Python API."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import Awaitable, Callable
from datetime import UTC
from decimal import Decimal

import pytest

from pyxoms import (
    ConfigError,
    DeliveryMode,
    JournalEntry,
    JournalOverflowError,
    MarketDataEntry,
    MarketDataStream,
    ProductId,
    SessionBoundary,
    WsConfig,
    WsError,
)
from pyxoms._pyxoms import _testing


def _frame(symbol: str, market_data: dict[str, object], ts: int = 1_700_000_000) -> str:
    return json.dumps(
        {
            "type": "Md",
            "timestamp": ts,
            "instrumentId": {"symbol": symbol, "marketId": "ROFX"},
            "marketData": market_data,
        }
    )


def _last(price: str, ts: int = 1_700_000_000) -> str:
    return _frame("SYNA", {"LA": {"price": price, "size": "1"}}, ts)


async def _collect(stream: MarketDataStream, count: int) -> list[JournalEntry]:
    entries: list[JournalEntry] = []
    while len(entries) < count:
        batch = await stream.wait_journal(timeout_ms=2_000)
        if not batch:
            break
        entries.extend(batch)
    return entries


async def _until(predicate: Callable[[], bool], what: str, timeout_s: float = 2.0) -> None:
    """Polls without blocking the loop; fails loudly instead of silently moving on."""
    deadline = time.monotonic() + timeout_s
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.005)


def _block_until(predicate: Callable[[], bool], what: str, timeout_s: float = 3.0) -> None:
    """Polls while blocking the event loop, so loop callbacks cannot run in the meantime."""
    deadline = time.monotonic() + timeout_s
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.002)


def _let_tokio_resolve_while_loop_blocked() -> None:
    """Blocks the loop briefly so a Tokio readiness wait can resolve before the next loop step.

    This only sets up the race under test. If Tokio is slower than this on a loaded runner, the
    cancel or steal lands before readiness instead: assertions still hold, the race is just not
    exercised on that run.
    """
    time.sleep(0.05)


async def _wait_closed(stream: MarketDataStream) -> None:
    await _until(lambda: stream.is_closed, "the stream to close")


def _journal_stream(
    frames: list[str],
    capacity: int,
    *,
    hold: _testing.SyntheticGate | None = None,
    reconnect_frames: list[str] | None = None,
) -> MarketDataStream:
    return _testing.create_synthetic_stream(
        frames,
        symbols=["SYNA"],
        ws_config=WsConfig(initial_backoff_ms=1, max_backoff_ms=1, jitter_ratio_pct=0),
        hold_open_gate=hold,
        reconnect_frames=reconnect_frames,
        delivery=DeliveryMode.journal(capacity),
    )


def test_delivery_mode_value_objects_validate_capacity() -> None:
    conflated = DeliveryMode.conflated()
    journal = DeliveryMode.journal(8)

    assert conflated.kind == "conflated"
    assert conflated.capacity is None
    assert journal.kind == "journal"
    assert journal.capacity == 8
    assert journal == DeliveryMode.journal(8)
    assert journal != conflated
    assert repr(journal) == "DeliveryMode.journal(capacity=8)"
    assert repr(conflated) == "DeliveryMode.conflated()"
    with pytest.raises(ConfigError):
        DeliveryMode.journal(0)
    with pytest.raises(ConfigError):
        DeliveryMode.journal(-1)


def test_journal_delivers_every_update_in_order_with_session_boundary() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        prices = ["100.10", "100.20", "100.30", "100.40", "100.50"]
        stream = _journal_stream(
            [_last(p, 1_700_000_000 + i) for i, p in enumerate(prices)], 64, hold=hold
        )

        async with stream:
            entries = await _collect(stream, 1 + len(prices))
            assert stream.journal_len == 0
            assert stream.journal_high_watermark is not None
            assert stream.journal_high_watermark >= 1
            hold.release()

        first = entries[0]
        assert isinstance(first, SessionBoundary)
        assert first.kind == "connected"
        assert first.sequence == 1
        assert first.at.tzinfo is UTC

        market = [e for e in entries if isinstance(e, MarketDataEntry)]
        # Conflated delivery would collapse these into the last price; the journal keeps all.
        assert [e.delta.last.price for e in market if e.delta.last] == [Decimal(p) for p in prices]
        assert [e.state.update_count for e in market] == [1, 2, 3, 4, 5]
        assert [e.sequence for e in entries] == [1, 2, 3, 4, 5, 6]
        assert all(e.received_at.tzinfo is UTC for e in market)
        assert market[0].delta.instrument == ProductId("SYNA")

    asyncio.run(run())


def test_drain_journal_respects_max_entries_and_validates_it() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        stream = _journal_stream([_last("1.00"), _last("2.00"), _last("3.00")], 16, hold=hold)

        async with stream:
            await _until(lambda: stream.journal_len == 4, "stream.journal_len == 4")
            first = stream.drain_journal(max_entries=2)
            rest = stream.drain_journal()
            with pytest.raises(ConfigError):
                stream.drain_journal(max_entries=0)
            with pytest.raises(ConfigError):
                _ = stream.wait_journal(max_entries=0)
            with pytest.raises(ConfigError):
                stream.journal(max_entries=0)
            hold.release()

        assert [e.sequence for e in first] == [1, 2]
        assert [e.sequence for e in rest] == [3, 4]

    asyncio.run(run())


def test_overflow_delivers_accepted_entries_then_raises_visible_error() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        stream = _journal_stream(
            [_last("1.00"), _last("2.00"), _last("3.00"), _last("4.00")], 3, hold=hold
        )
        await stream.start()
        await _wait_closed(stream)

        accepted = stream.drain_journal()
        assert [e.sequence for e in accepted] == [1, 2, 3]
        assert isinstance(accepted[0], SessionBoundary)

        with pytest.raises(JournalOverflowError) as exc:
            stream.drain_journal()
        err = exc.value
        assert isinstance(err, WsError)
        assert err.capacity == 3
        assert err.last_accepted_sequence == 3
        assert err.product == ProductId("SYNA")
        assert "journal capacity of 3 entries exhausted" in str(err)
        assert "drain the journal faster or increase its capacity" in str(err)

        with pytest.raises(JournalOverflowError):
            await stream.wait_journal(timeout_ms=50)
        with pytest.raises(JournalOverflowError):
            async for _batch in stream.journal():
                pass

        events = [e.kind for e in stream.drain_events()]
        assert "journal_overflow" in events
        assert stream.is_closed is True
        assert stream.stats().state == "closed"
        hold.release()
        await stream.close()

    asyncio.run(run())


def test_session_boundary_overflow_reports_no_product() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        # Connected + one update fill capacity 2; the Disconnected boundary overflows.
        stream = _journal_stream([_last("1.00")], 2, hold=hold, reconnect_frames=[_last("2.00")])
        await stream.start()
        await _wait_closed(stream)

        assert len(stream.drain_journal()) == 2
        with pytest.raises(JournalOverflowError) as exc:
            stream.drain_journal()
        assert exc.value.product is None
        assert "(rejected session boundary)" in str(exc.value)
        hold.release()
        await stream.close()

    asyncio.run(run())


def test_each_mode_only_exposes_its_own_read_path() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        conflated = _testing.create_synthetic_stream(
            [_last("1.00")], symbols=["SYNA"], hold_open_gate=hold
        )
        assert conflated.journal_len is None
        assert conflated.journal_high_watermark is None
        with pytest.raises(ConfigError):
            conflated.drain_journal()
        with pytest.raises(ConfigError):
            _ = conflated.wait_journal()
        with pytest.raises(ConfigError):
            conflated.journal()

        journal_hold = _testing.SyntheticGate()
        journal = _journal_stream([_last("1.00")], 8, hold=journal_hold)
        async with journal:
            with pytest.raises(ConfigError):
                journal.drain_dirty()
            with pytest.raises(ConfigError):
                _ = journal.wait_dirty()
            with pytest.raises(ConfigError):
                async for _batch in journal:
                    pass
            await _collect(journal, 2)
            # State accessors keep working in journal mode.
            quote = journal.get_quote("SYNA")
            assert quote is not None and quote.last is not None
            assert quote.last.price == Decimal("1.00")
            assert len(journal.snapshot()) == 1
            journal_hold.release()
        hold.release()

    asyncio.run(run())


def test_market_data_delta_distinguishes_omitted_and_cleared_books() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        frames = [
            _frame(
                "SYNA",
                {
                    "BI": [{"price": "99.00", "size": "5"}],
                    "OF": [{"price": "101.00", "size": "5"}],
                },
            ),
            _frame("SYNA", {"BI": []}),
            _frame("SYNA", {"LA": {"price": "100.00", "size": "1"}}),
        ]
        stream = _journal_stream(frames, 16, hold=hold)
        async with stream:
            entries = await _collect(stream, 4)
            hold.release()

        snapshot, cleared, trade = [e for e in entries if isinstance(e, MarketDataEntry)]
        assert snapshot.delta.bids is not None and len(snapshot.delta.bids) == 1
        assert cleared.delta.bids == ()
        assert cleared.delta.offers is None
        assert cleared.state.bids == ()
        assert len(cleared.state.offers) == 1
        assert trade.delta.bids is None
        assert trade.delta.last is not None and trade.delta.last.price == Decimal("100.00")

    asyncio.run(run())


def test_journal_iterator_stops_cleanly_on_close() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        stream = _journal_stream([_last("1.00"), _last("2.00")], 16, hold=hold)
        seen: list[JournalEntry] = []
        async with stream:
            async for batch in stream.journal(max_entries=10):
                seen.extend(batch)
                if len(seen) >= 3:
                    # Close while the socket is still open, so no disconnect is journaled.
                    await stream.close()
        hold.release()
        assert [e.sequence for e in seen] == [1, 2, 3]
        # A clean close is not an error: reads after it return no entries.
        assert stream.drain_journal() == []

    asyncio.run(run())


def test_async_reads_return_pending_entries_before_overflow_error() -> None:
    async def run() -> None:
        for reader in ("wait_journal", "journal"):
            hold = _testing.SyntheticGate()
            stream = _journal_stream([_last("1.00"), _last("2.00"), _last("3.00")], 3, hold=hold)
            await stream.start()
            await _wait_closed(stream)

            got: list[int] = []
            with pytest.raises(JournalOverflowError):
                if reader == "wait_journal":
                    while True:
                        batch = await stream.wait_journal(timeout_ms=500, max_entries=2)
                        got.extend(e.sequence for e in batch)
                else:
                    async for batch in stream.journal(max_entries=2):
                        got.extend(e.sequence for e in batch)
            assert got == [1, 2, 3], reader
            hold.release()
            await stream.close()

    asyncio.run(run())


def test_wait_journal_returns_empty_after_clean_close() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        stream = _journal_stream([_last("1.00")], 8, hold=hold)
        async with stream:
            assert len(await _collect(stream, 2)) == 2
        hold.release()
        assert await stream.wait_journal(timeout_ms=500) == []

    asyncio.run(run())


def test_cancelled_wait_journal_never_loses_entries() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        stream = _journal_stream([_last("1.00"), _last("2.00"), _last("3.00")], 16, hold=hold)
        async with stream:
            await _until(lambda: stream.journal_len == 4, "stream.journal_len == 4")
            task = asyncio.create_task(stream.wait_journal())
            await asyncio.sleep(0)
            # Let the Rust side finish while the loop is blocked, then cancel before delivery.
            _let_tokio_resolve_while_loop_blocked()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert [e.sequence for e in stream.drain_journal()] == [1, 2, 3, 4]
            hold.release()

    asyncio.run(run())


def test_wait_journal_releases_the_gil_while_waiting() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        stream = _journal_stream([], 8, hold=hold)
        ticks = 0
        stop = threading.Event()

        def spin() -> None:
            nonlocal ticks
            while not stop.is_set():
                ticks += 1

        async with stream:
            await _collect(stream, 1)  # connected boundary
            worker = threading.Thread(target=spin)
            worker.start()
            assert await stream.wait_journal(timeout_ms=200) == []
            stop.set()
            worker.join()
            hold.release()
        assert ticks > 1_000

    asyncio.run(run())


def test_subscribe_after_overflow_does_not_deadlock_with_concurrent_drain() -> None:
    script = textwrap.dedent(
        """
        import asyncio, json, threading
        from pyxoms import DeliveryMode, JournalOverflowError
        from pyxoms._pyxoms import _testing

        def frame(price):
            return json.dumps({"type": "Md", "timestamp": 1700000000,
                "instrumentId": {"symbol": "SYNA", "marketId": "ROFX"},
                "marketData": {"LA": {"price": price, "size": "1"}}})

        async def main():
            hold = _testing.SyntheticGate()
            stream = _testing.create_synthetic_stream(
                [frame("1.00"), frame("2.00"), frame("3.00")], symbols=["SYNA"],
                hold_open_gate=hold, delivery=DeliveryMode.journal(2))
            await stream.start()
            while not stream.is_closed:
                await asyncio.sleep(0.005)
            stop = threading.Event()
            def hammer():
                while not stop.is_set():
                    stream.drain_events()
            worker = threading.Thread(target=hammer, daemon=True)
            worker.start()
            for _ in range(50):
                try:
                    await stream.subscribe(["SYNA"])
                except JournalOverflowError:
                    pass
            stop.set()
            worker.join()
            hold.release()
            await stream.close()

        asyncio.run(main())
        print("ok")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=60
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"


def test_journal_read_cancelled_before_start_emits_no_runtime_warning() -> None:
    script = textwrap.dedent(
        """
        import asyncio, gc, warnings
        from pyxoms import DeliveryMode
        from pyxoms._pyxoms import _testing

        warnings.simplefilter("error")

        async def main():
            hold = _testing.SyntheticGate()
            stream = _testing.create_synthetic_stream(
                [], symbols=["SYNA"], hold_open_gate=hold, delivery=DeliveryMode.journal(4))
            async with stream:
                for make in (lambda: stream.wait_journal(), lambda: stream.journal().__anext__()):
                    task = asyncio.ensure_future(make())
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
                hold.release()
            gc.collect()

        asyncio.run(main())
        print("ok")
        """
    )
    result = subprocess.run(
        [sys.executable, "-W", "error", "-c", script], capture_output=True, text=True, timeout=60
    )
    assert result.returncode == 0, result.stderr
    assert "never awaited" not in result.stderr
    assert result.stdout.strip() == "ok"


def test_journal_iterator_keeps_waiting_when_another_reader_drains_first() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        stream = _journal_stream([_last("1.00"), _last("2.00"), _last("3.00")], 16, hold=hold)
        async with stream:
            await _until(lambda: stream.journal_len == 4, "stream.journal_len == 4")
            iterator = stream.journal()
            task = asyncio.ensure_future(iterator.__anext__())
            await asyncio.sleep(0)
            _let_tokio_resolve_while_loop_blocked()
            # Another reader empties the journal before the iterator's drain step runs.
            assert len(stream.drain_journal()) == 4
            await asyncio.sleep(0.05)
            # The stream is still open, so the iterator must keep waiting, not stop.
            assert not task.done()
            await stream.close()
            await _until(lambda: task.done(), "task.done()")
            assert task.done()
            assert isinstance(task.exception(), StopAsyncIteration)
        hold.release()

    asyncio.run(run())


def test_wait_journal_keeps_waiting_when_another_reader_drains_first() -> None:
    async def run() -> None:
        for timeout_ms in (None, 400):
            hold = _testing.SyntheticGate()
            stream = _journal_stream([_last("1.00"), _last("2.00")], 16, hold=hold)
            async with stream:

                def three_pending(s: MarketDataStream = stream) -> bool:
                    return s.journal_len == 3

                await _until(three_pending, "three pending entries")
                started = time.monotonic()
                task = asyncio.ensure_future(stream.wait_journal(timeout_ms=timeout_ms))
                await asyncio.sleep(0)
                _let_tokio_resolve_while_loop_blocked()
                assert len(stream.drain_journal()) == 3
                await asyncio.sleep(0.05)
                # Not an empty batch on a live stream: keep waiting (until the deadline, if any).
                assert not task.done(), timeout_ms
                if timeout_ms is None:
                    await stream.close()
                assert await asyncio.wait_for(task, 5) == []
                if timeout_ms is not None:
                    assert time.monotonic() - started >= 0.3
            hold.release()

    asyncio.run(run())


def test_cancelled_wait_dirty_keeps_the_dirty_flag() -> None:
    async def run() -> None:
        hold = _testing.SyntheticGate()
        stream = _testing.create_synthetic_stream(
            [_last("1.00"), _frame("SYNB", {"LA": {"price": "2.00", "size": "1"}})],
            symbols=["SYNA", "SYNB"],
            hold_open_gate=hold,
        )
        async with stream:
            await _until(
                lambda: stream.stats().md_frames_processed == 2,
                "stream.stats().md_frames_processed == 2",
            )
            task = asyncio.create_task(stream.wait_dirty())
            await asyncio.sleep(0)
            _let_tokio_resolve_while_loop_blocked()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert sorted(q.instrument.symbol for q in stream.drain_dirty()) == ["SYNA", "SYNB"]
            hold.release()

    asyncio.run(run())


@pytest.mark.parametrize("reader", ["wait_dirty", "anext", "wait_journal", "journal_iter"])
def test_cancel_during_retry_never_loses_the_next_update(reader: str) -> None:
    """A read that lost a race and is cancelled during its second wait leaves the data intact."""

    async def run() -> None:
        journal = reader in ("wait_journal", "journal_iter")
        frames_gate = _testing.SyntheticGate()
        hold = _testing.SyntheticGate()
        stream = _testing.create_synthetic_stream(
            [_last("1.00")],
            symbols=["SYNA", "SYNB"],
            ws_config=WsConfig(initial_backoff_ms=300, max_backoff_ms=300, jitter_ratio_pct=0),
            wait_gate_before_frames=frames_gate,
            hold_open_gate=hold,
            reconnect_frames=[_frame("SYNB", {"LA": {"price": "2.00", "size": "1"}})],
            delivery=DeliveryMode.journal(64) if journal else None,
        )

        def read() -> Awaitable[object]:
            if reader == "wait_dirty":
                return stream.wait_dirty()
            if reader == "anext":
                return stream.__anext__()
            if reader == "wait_journal":
                return stream.wait_journal()
            return stream.journal().__anext__()

        async with stream:
            if journal:
                await _until(lambda: bool(stream.journal_len), "stream.journal_len")
                stream.drain_journal()  # connected boundary
            first = asyncio.ensure_future(read())
            second = asyncio.ensure_future(read())
            await asyncio.sleep(0.02)
            frames_gate.release()
            done, pending = await asyncio.wait(
                {first, second}, timeout=3, return_when=asyncio.FIRST_COMPLETED
            )
            assert len(done) == 1 and len(pending) == 1
            loser = pending.pop()
            await asyncio.sleep(0.05)
            assert not loser.done()  # it lost the race and is waiting again
            # Block the loop until the reconnect delivers SYNB, so the loser's second readiness
            # resolves on Tokio, then cancel it before its drain step can run.
            _block_until(lambda: stream.stats().md_frames_processed == 2, "the reconnect frame")
            _let_tokio_resolve_while_loop_blocked()
            loser.cancel()
            with pytest.raises(asyncio.CancelledError):
                await loser
            if journal:
                symbols = [
                    e.state.instrument.symbol
                    for e in stream.drain_journal()
                    if isinstance(e, MarketDataEntry)
                ]
            else:
                symbols = [q.instrument.symbol for q in stream.drain_dirty()]
            assert "SYNB" in symbols
            hold.release()

    asyncio.run(run())
