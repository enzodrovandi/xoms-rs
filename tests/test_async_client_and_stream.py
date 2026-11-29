from __future__ import annotations

import asyncio
import json
from decimal import Decimal

import pytest

from pyxoms import AuthError, ProductId, RestError, WsConfig, WsError
from pyxoms._pyxoms import _testing


def _md_frame(symbol: str, price: str, ts: int = 1_700_000_000) -> str:
    return json.dumps(
        {
            "type": "Md",
            "timestamp": ts,
            "instrumentId": {"symbol": symbol, "marketId": "ROFX"},
            "marketData": {
                "BI": [{"price": price, "size": "10"}],
                "LA": {"price": price, "size": "2"},
            },
        }
    )


def test_client_fetch_catalog_via_asyncio_run_and_auth_401() -> None:
    catalog_json = json.dumps(
        [
            {
                "instrumentId": {"symbol": "SYNFUT/MAR26", "marketId": "ROFX"},
                "minPriceIncrement": "0.10",
            },
            {
                "instrumentId": {"symbol": "MERV - XMEV - PESOS - 7D", "marketId": "ROFX"},
            },
        ]
    )
    client = _testing.create_synthetic_client(catalog_json)
    catalog = asyncio.run(client.fetch_catalog())
    assert len(catalog) == 2
    fut = catalog.get("SYNFUT/MAR26")
    assert fut is not None and fut.min_price_increment == Decimal("0.10")

    failing_client = _testing.create_synthetic_client("[]", auth_status=401)
    with pytest.raises(AuthError) as auth_exc:
        asyncio.run(failing_client.fetch_instruments_all())
    assert auth_exc.value.status == 401

    rate_limited = _testing.create_synthetic_client(
        "[]",
        http_status=429,
        retry_after_secs=7,
        max_retries=0,
    )
    with pytest.raises(RestError) as rl_exc:
        asyncio.run(rate_limited.fetch_instruments_all())
    assert rl_exc.value.status == 429
    assert rl_exc.value.retry_after_secs == 7
    assert rl_exc.value.path == "/rest/instruments/all"

    server_err = _testing.create_synthetic_client("[]", http_status=503, max_retries=0)
    with pytest.raises(RestError) as srv_exc:
        asyncio.run(server_err.fetch_instruments_all())
    assert srv_exc.value.status == 503
    assert srv_exc.value.retry_after_secs is None
    assert srv_exc.value.path == "/rest/instruments/all"


def test_client_releases_gil_and_cancels_cleanly_without_loop_errors() -> None:
    async def run() -> None:
        loop = asyncio.get_running_loop()
        loop_errors: list[dict[str, object]] = []
        loop.set_exception_handler(lambda _lp, ctx: loop_errors.append(ctx))

        # 1. GIL / event-loop non-blocking proof using SyntheticGate
        gate = _testing.SyntheticGate()
        client = _testing.create_synthetic_client(
            json.dumps([{"instrumentId": {"symbol": "SYNA", "marketId": "ROFX"}}]),
            wait_gate=gate,
        )

        progressed = 0

        async def driver() -> None:
            nonlocal progressed
            while not gate.is_released:
                progressed += 1
                if progressed >= 3:
                    gate.release()
                await asyncio.sleep(0)

        fetch_task = asyncio.create_task(client.fetch_catalog())
        driver_task = asyncio.create_task(driver())
        catalog, _ = await asyncio.gather(fetch_task, driver_task)
        assert progressed >= 3
        assert len(catalog) == 1

        # 2. Task cancellation safety on fetch_catalog
        blocked_gate = _testing.SyntheticGate()
        blocked_client = _testing.create_synthetic_client("[]", wait_gate=blocked_gate)
        cancel_task = asyncio.create_task(blocked_client.fetch_catalog())
        await asyncio.sleep(0)
        cancel_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancel_task

        # 3. Simultaneous release + cancel race must never trigger InvalidStateError
        race_gate = _testing.SyntheticGate()
        race_client = _testing.create_synthetic_client("[]", wait_gate=race_gate)
        race_task = asyncio.create_task(race_client.fetch_catalog())
        await asyncio.sleep(0)
        race_gate.release()
        race_task.cancel()
        try:
            await race_task
        except asyncio.CancelledError:
            pass
        await asyncio.sleep(0)

        assert loop_errors == []

    asyncio.run(run())


def test_stream_wait_dirty_cancel_preserves_background_actor_and_frames() -> None:
    async def run() -> None:
        loop = asyncio.get_running_loop()
        loop_errors: list[dict[str, object]] = []
        loop.set_exception_handler(lambda _lp, ctx: loop_errors.append(ctx))

        wait_gate = _testing.SyntheticGate()
        hold_gate = _testing.SyntheticGate()
        stream = _testing.create_synthetic_stream(
            [_md_frame("SYNA", "105.50")],
            symbols=["SYNA"],
            wait_gate_before_frames=wait_gate,
            hold_open_gate=hold_gate,
        )

        async with stream:
            assert stream.stats().state == "connected"

            waiter = asyncio.create_task(stream.wait_dirty())
            await asyncio.sleep(0)
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter

            # Stream must stay alive and deliver the gated batch once released.
            wait_gate.release()
            batch = await stream.wait_dirty(timeout_ms=2_000)
            assert len(batch) == 1
            assert batch[0].best_bid is not None
            assert batch[0].best_bid.price == Decimal("105.50")

            # Timeout on idle open stream returns empty list cleanly.
            idle = await stream.wait_dirty(timeout_ms=15)
            assert idle == []
            hold_gate.release()

        assert stream.is_closed is True
        assert loop_errors == []

    asyncio.run(run())


def test_stream_burst_conflation_pruning_and_reconnect() -> None:
    async def run() -> None:
        # 5,000 synthetic frames across 20 symbols + 1 missing-product poisoning frame
        frames: list[str] = [
            json.dumps({"status": "ERROR", "description": "Product BADSYM:ROFX don't exist"})
        ]
        for i in range(5_000):
            sym = f"SYNTH{i % 20}"
            price = f"{100 + (i % 50)}.25"
            frames.append(_md_frame(sym, price, ts=1_700_000_000 + i))

        hold_gate = _testing.SyntheticGate()
        stream = _testing.create_synthetic_stream(
            frames,
            symbols=[*(f"SYNTH{i}" for i in range(20)), "BADSYM"],
            hold_open_gate=hold_gate,
        )

        async with stream:
            while stream.stats().md_frames_processed < 5_000:
                batch = await stream.wait_dirty(timeout_ms=2_000)
                if not batch:
                    break

            snap = stream.snapshot()
            assert len(snap) == 20
            assert sum(q.update_count for q in snap) == 5_000
            stats = stream.stats()
            assert stats.md_frames_processed == 5_000
            assert stats.products_pruned == 1
            assert stream.pruned_products() == [ProductId("BADSYM", "ROFX")]

            events = stream.drain_events()
            assert any(
                e.kind == "product_pruned" and e.symbol == "BADSYM" and e.market_id == "ROFX"
                for e in events
            )
            hold_gate.release()

        # Reconnect + delta merge + async iteration (terminated cleanly via close())
        ws_cfg = WsConfig(
            initial_backoff_ms=1,
            max_backoff_ms=5,
            jitter_ratio_pct=0,
            max_reconnect_attempts=3,
        )
        conn1_frames = [
            json.dumps(
                {
                    "type": "Md",
                    "timestamp": 1_700_000_000,
                    "instrumentId": {"symbol": "MERV - XMEV - SYNA - CI", "marketId": "ROFX"},
                    "marketData": {"BI": [{"price": "500.25", "size": "10"}]},
                }
            )
        ]
        conn2_frames = [
            json.dumps(
                {
                    "type": "Md",
                    "timestamp": 1_700_000_005,
                    "instrumentId": {"symbol": "MERV - XMEV - SYNA - CI", "marketId": "ROFX"},
                    "marketData": {"LA": {"price": "501.00", "size": "1"}},
                }
            )
        ]
        reconn_hold = _testing.SyntheticGate()
        reconn_stream = _testing.create_synthetic_stream(
            conn1_frames,
            symbols=["MERV - XMEV - SYNA - CI"],
            ws_config=ws_cfg,
            hold_open_gate=reconn_hold,
            reconnect_frames=conn2_frames,
        )

        async with reconn_stream:
            batches = []
            async for batch in reconn_stream:
                batches.extend(batch)
                if reconn_stream.stats().md_frames_processed >= 2:
                    reconn_hold.release()
                    await reconn_stream.close()
            assert len(batches) >= 1

            byma = reconn_stream.byma_settlements("SYNA")
            assert byma.ci is not None
            assert byma.ci.best_bid is not None and byma.ci.best_bid.price == Decimal("500.25")
            assert byma.ci.last is not None and byma.ci.last.price == Decimal("501.00")
            assert byma.t24h is None
            assert reconn_stream.stats().connections_established >= 2

        # Dynamic subscribe + idempotent close
        hold_dyn = _testing.SyntheticGate()
        dyn_stream = _testing.create_synthetic_stream(
            [_md_frame("SYNA", "10.0")],
            symbols=["SYNA"],
            hold_open_gate=hold_dyn,
        )
        await dyn_stream.subscribe(["MERV - XMEV - PESOS - 7D"])
        await dyn_stream.start()
        await dyn_stream.subscribe_products([ProductId("SYNB")])
        first = await dyn_stream.wait_dirty(timeout_ms=2_000)
        assert len(first) == 1
        hold_dyn.release()
        await dyn_stream.close()
        await dyn_stream.close()
        assert dyn_stream.is_closed is True

    asyncio.run(run())


def test_unawaited_stream_coroutines_have_no_eager_side_effects() -> None:
    async def run() -> None:
        hold_gate = _testing.SyntheticGate()
        stream = _testing.create_synthetic_stream(
            [_md_frame("SYNA", "10.0")],
            symbols=["SYNA"],
            hold_open_gate=hold_gate,
        )

        # Creating and closing start() without awaiting must NOT spawn the actor.
        start_coro = stream.start()
        start_coro.close()
        await asyncio.sleep(0)
        assert stream.stats().state == "disconnected"
        assert stream.stats().connections_established == 0

        await stream.start()
        assert stream.stats().state == "connected"

        # Creating and closing close() without awaiting must NOT shut down the actor.
        close_coro = stream.close()
        close_coro.close()
        await asyncio.sleep(0)
        assert stream.is_closed is False

        batch = await stream.wait_dirty(timeout_ms=2_000)
        assert len(batch) == 1
        assert batch[0].best_bid is not None
        assert batch[0].best_bid.price == Decimal("10.0")

        hold_gate.release()
        await stream.close()
        assert stream.is_closed is True

    asyncio.run(run())


def test_stream_supports_cable_byma_other_and_custom_subscription_entries() -> None:
    async def run() -> None:
        ws_cfg = WsConfig(subscription_entries=["BI", "OF", "LA"])
        hold_gate = _testing.SyntheticGate()
        stream = _testing.create_synthetic_stream(
            [
                _md_frame("MERV - XMEV - SYNB30 - 72hs", "250.50", ts=1_700_000_000),
                _md_frame("MERV - XMEV - CABLE - 1D", "42.25", ts=1_700_000_001),
            ],
            symbols=["MERV - XMEV - SYNB30 - 72hs"],
            ws_config=ws_cfg,
            hold_open_gate=hold_gate,
        )

        async with stream:
            await stream.subscribe(["MERV - XMEV - CABLE - 1D"])
            while stream.stats().md_frames_processed < 2:
                batch = await stream.wait_dirty(timeout_ms=2_000)
                if not batch:
                    break

            q_other = stream.get_quote("MERV - XMEV - SYNB30 - 72hs")
            assert q_other is not None and q_other.parsed_symbol is not None
            assert q_other.parsed_symbol.kind == "byma_other"
            assert q_other.parsed_symbol.byma_ticker == "SYNB30"
            assert q_other.settlement is None

            cable_curve = stream.caucion_curve("CABLE")
            assert cable_curve.currency == "CABLE"
            assert cable_curve.iso_code == "USD"
            assert len(cable_curve) == 1
            shortest = cable_curve.shortest()
            assert shortest is not None and shortest[0] == 1
            assert shortest[1].last is not None and shortest[1].last.price == Decimal("42.25")
            assert stream.caucion_curve("DOLAR").is_empty is True

            hold_gate.release()

    asyncio.run(run())


def test_async_panic_surfaces_as_runtime_error_and_start_timeout_closes_stream() -> None:
    async def run() -> None:
        with pytest.raises(RuntimeError, match="panic"):
            await _testing.trigger_async_panic()

        blocked_connect = _testing.SyntheticGate()
        stream = _testing.create_synthetic_stream(
            [],
            symbols=["SYNA"],
            connect_gate=blocked_connect,
        )
        with pytest.raises(WsError):
            await stream.start(timeout_ms=25)
        assert stream.is_closed is True
        blocked_connect.release()

    asyncio.run(run())
