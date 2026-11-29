from __future__ import annotations

import json
import threading
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

import pyxoms
from pyxoms import (
    ConfigError,
    Conflator,
    Credentials,
    InstrumentCatalog,
    ParsedSymbol,
    ProductId,
    ProtocolError,
    RetryPolicy,
    WsConfig,
    WsError,
    XomsConfig,
)


def _assert_frozen(obj: object, attr: str, value: object) -> None:
    with pytest.raises(AttributeError):
        setattr(obj, attr, value)


def _synth_creds() -> Credentials:
    return Credentials("synth-py-user", "synth-py-secret-99!", "ACC-SYNTH-01")


def test_credentials_and_config_redaction_and_guards(monkeypatch: pytest.MonkeyPatch) -> None:
    creds = _synth_creds()
    assert creds.has_account is True
    for rendered in (repr(creds), str(creds)):
        assert "synth-py-user" not in rendered
        assert "synth-py-secret-99!" not in rendered
        assert "ACC-SYNTH-01" not in rendered

    cfg = XomsConfig(
        "REMARKET",
        "https://api.remarkets.example.test",
        "wss://api.remarkets.example.test/",
        creds,
    )
    assert cfg.is_remarket is True
    assert cfg.is_live is False
    assert cfg.env == "REMARKET"
    assert "synth-py-secret-99!" not in repr(cfg)
    assert "synth-py-user" not in repr(cfg)

    with pytest.raises(ConfigError):
        XomsConfig(
            "REMARKET",
            "https://api.broker.example.test/remarkets",
            "wss://api.remarkets.example.test/",
            creds,
        )
    with pytest.raises(ConfigError):
        XomsConfig(
            "LIVE:ECO",
            "http://api.broker.example.test",
            "wss://api.broker.example.test/",
            creds,
        )
    with pytest.raises(ConfigError):
        XomsConfig(
            "LIVE",
            "https://user:pass@api.broker.example.test",
            "wss://api.broker.example.test/",
            creds,
        )
    with pytest.raises(ConfigError, match="LIVE:<BROKER>"):
        XomsConfig(
            "ECO",
            "https://api.broker.example.test",
            "wss://api.broker.example.test/",
            creds,
        )

    monkeypatch.setenv("XOMS_ENV", "LIVE:ECO")
    monkeypatch.setenv("XOMS_API_URL", "https://api.broker.example.test")
    monkeypatch.setenv("XOMS_WS_URL", "wss://api.broker.example.test/")
    monkeypatch.setenv("XOMS_USER", "synth-env-user")
    monkeypatch.setenv("XOMS_PASSWORD", "synth-env-pass!")
    env_cfg = XomsConfig.from_env()
    assert env_cfg.env == "LIVE:ECO"
    assert env_cfg.is_live is True
    assert "synth-env-pass!" not in repr(env_cfg)


def test_ws_config_validation_and_frozen_immutability() -> None:
    with pytest.raises(WsError):
        WsConfig(max_symbols_per_batch=0)
    with pytest.raises(WsError):
        WsConfig(subscription_level=9)
    with pytest.raises(WsError):
        WsConfig(heartbeat_interval_ms=30_000, idle_timeout_ms=30_000)
    with pytest.raises(WsError):
        WsConfig(subscription_entries=[])
    with pytest.raises(WsError):
        WsConfig(subscription_entries=["TC"])

    creds = _synth_creds()
    cfg = XomsConfig(
        "REMARKET",
        "https://api.remarkets.example.test",
        "wss://api.remarkets.example.test/",
        creds,
    )
    ws_cfg = WsConfig()
    assert ws_cfg.subscription_entries is None
    custom_ws = WsConfig(subscription_entries=["BI", "of", "LA", "BI"])
    assert custom_ws.subscription_entries == ("BI", "OF", "LA")
    retry = RetryPolicy()
    pid = ProductId("SYNA")
    parsed = ParsedSymbol.parse("MERV - XMEV - SYNA - 24hs")
    caucion = pyxoms.CaucionSymbol.parse("MERV - XMEV - PESOS - 7D")
    cable = pyxoms.CaucionSymbol.parse("MERV - XMEV - CABLE - 1D")
    assert cable.currency == "CABLE"
    assert cable.iso_code == "USD"
    assert cable.term_days == 1
    assert ParsedSymbol.parse("MERV - XMEV - CABLE - 1D").kind == "byma_caucion"

    for suffix in ("72hs", "T0", "T1", "T2", "CN", "PL"):
        sym_other = ParsedSymbol.parse(f"MERV - XMEV - SYNB30 - {suffix}")
        assert sym_other.kind == "byma_other"
        assert sym_other.byma_ticker == "SYNB30"
        assert sym_other.settlement is None

    for bad_sym in ("MERV - XMEV - SYNA - 1D", "MERV - XMEV - SYNA - BOGUS"):
        with pytest.raises(ProtocolError):
            ParsedSymbol.parse(bad_sym)

    for obj, attr, val in (
        (creds, "has_account", False),
        (cfg, "env", "LIVE"),
        (ws_cfg, "subscription_level", 2),
        (retry, "max_retries", 9),
        (pid, "symbol", "OTHER"),
        (parsed, "raw", "OTHER"),
        (caucion, "term_days", 14),
    ):
        _assert_frozen(obj, attr, val)

    assert len({ProductId("SYNA"), ProductId("SYNA", "ROFX")}) == 1
    assert len({caucion, pyxoms.CaucionSymbol.parse("MERV - XMEV - PESOS - 7D")}) == 1


def test_catalog_preserves_decimals_utc_dates_byma_and_caucion() -> None:
    payload = json.dumps(
        {
            "status": "OK",
            "instruments": [
                {
                    "instrumentId": {"symbol": "SYNFUT/MAR26", "marketId": "ROFX"},
                    "segment": {"marketSegmentId": "DDF"},
                    "cfiCode": "FXXXSX",
                    "currency": "ARS",
                    "maturityDate": "2026-03-31",
                    "minPriceIncrement": "0.25",
                    "tickSize": "0.5",
                    "contractMultiplier": "1000",
                },
                {
                    "instrumentId": {"symbol": "MERV - XMEV - SYNA - CI", "marketId": "ROFX"},
                    "segment": "DDA",
                    "currency": "ARS",
                },
                {
                    "instrumentId": {"symbol": "MERV - XMEV - SYNA - 24hs", "marketId": "ROFX"},
                    "segment": "DDA",
                    "currency": "ARS",
                },
                {
                    "instrumentId": {"symbol": "MERV - XMEV - PESOS - 30D", "marketId": "ROFX"},
                    "segment": "DDA",
                    "currency": "ARS",
                },
                {
                    "instrumentId": {"symbol": "MERV - XMEV - PESOS - 1D", "marketId": "ROFX"},
                    "segment": "DDA",
                    "currency": "ARS",
                },
                {
                    "instrumentId": {"symbol": "MERV - XMEV - CABLE - 3D", "marketId": "ROFX"},
                    "segment": "DDA",
                    "currency": "USD",
                },
                {
                    "instrumentId": {"symbol": "MERV - XMEV - SYNB30 - 72hs", "marketId": "ROFX"},
                    "segment": "DDA",
                    "currency": "USD",
                },
            ],
        }
    )

    catalog = InstrumentCatalog.parse_json(payload)
    assert len(catalog) == 7
    assert catalog.is_empty is False
    assert catalog.contains("SYNFUT/MAR26")

    fut = catalog.get("SYNFUT/MAR26")
    assert fut is not None
    assert fut.maturity_date == date(2026, 3, 31)
    assert isinstance(fut.min_price_increment, Decimal)
    assert not isinstance(fut.min_price_increment, float)
    assert fut.min_price_increment == Decimal("0.25")
    assert fut.tick_size == Decimal("0.5")
    assert fut.contract_multiplier == Decimal("1000")

    _assert_frozen(fut, "symbol", "MUTATED")
    _assert_frozen(catalog, "is_empty", True)

    byma = catalog.byma_settlements("SYNA")
    assert byma.ci is not None and byma.ci.symbol == "MERV - XMEV - SYNA - CI"
    assert byma.t24h is not None and byma.t24h.symbol == "MERV - XMEV - SYNA - 24hs"
    assert byma.t48h is None
    assert byma.get("24hs") == byma.t24h

    curve = catalog.caucion_curve("PESOS")
    assert curve.currency == "PESOS"
    assert curve.iso_code == "ARS"
    assert [days for days, _ in curve.items()] == [1, 30]
    shortest = curve.shortest()
    longest = curve.longest()
    assert shortest is not None and shortest[0] == 1
    assert longest is not None and longest[0] == 30
    assert len(catalog.filter_by_segment("DDA")) == 6

    reloaded = InstrumentCatalog.parse_json(catalog.to_json())
    assert len(reloaded) == len(catalog)
    assert reloaded.symbols() == catalog.symbols()
    reloaded_fut = reloaded.get("SYNFUT/MAR26")
    assert reloaded_fut is not None
    assert reloaded_fut.maturity_date == date(2026, 3, 31)
    assert reloaded_fut.min_price_increment == Decimal("0.25")
    assert reloaded.caucion_curve("CABLE").currency == "CABLE"
    assert [days for days, _ in reloaded.caucion_curve("CABLE").items()] == [3]
    assert reloaded.caucion_curve("DOLAR").is_empty is True
    other_inst = reloaded.get("MERV - XMEV - SYNB30 - 72hs")
    assert other_inst is not None and other_inst.parsed is not None
    assert other_inst.parsed.kind == "byma_other"

    mixed_payload = json.dumps(
        [
            {"instrumentId": {"symbol": "SYNBAD_ROW", "marketId": "ROFX"}, "tickSize": "N/A"},
            {"instrumentId": {"symbol": "SYNGOOD_ROW", "marketId": "ROFX"}, "tickSize": "0.25"},
        ]
    )
    resilient = InstrumentCatalog.parse_json(mixed_payload)
    assert len(resilient) == 1
    assert resilient.skipped_count == 1
    assert resilient.contains("SYNGOOD_ROW")
    assert not resilient.contains("SYNBAD_ROW")


def test_conflator_delta_merge_book_clear_and_batch_gil_release() -> None:
    conflator = Conflator()

    snap = json.dumps(
        {
            "type": "Md",
            "timestamp": 1_700_000_000,
            "instrumentId": {"symbol": "MERV - XMEV - SYNA - 24hs", "marketId": "ROFX"},
            "marketData": {
                "BI": [{"price": "100.125", "size": "10"}],
                "OF": [{"price": "100.875", "size": "5"}],
                "LA": {"price": "100.50", "size": "2", "date": 1_700_000_000_000},
                "OP": "99.0",
            },
        }
    )
    q1 = conflator.ingest_json(snap)
    assert isinstance(q1.timestamp, datetime)
    assert q1.timestamp.tzinfo == UTC
    assert q1.settlement == "24hs"
    assert q1.best_bid is not None
    assert isinstance(q1.best_bid.price, Decimal)
    assert q1.best_bid.price == Decimal("100.125")
    assert isinstance(q1.bids, tuple)
    assert q1.last is not None and q1.last.date is not None and q1.last.date.tzinfo == UTC

    _assert_frozen(q1, "sequence", 999)
    _assert_frozen(q1.best_bid, "price", Decimal("0"))

    # Partial delta preserves BI/OF/OP and explicit BI: [] clears bids only.
    delta = json.dumps(
        {
            "type": "Md",
            "timestamp": 1_700_000_001,
            "instrumentId": {"symbol": "MERV - XMEV - SYNA - 24hs", "marketId": "ROFX"},
            "marketData": {"BI": [], "LA": {"price": "101.00", "size": "3"}},
        }
    )
    q2 = conflator.ingest_json(delta)
    assert q2.bids == ()
    assert q2.best_offer is not None and q2.best_offer.price == Decimal("100.875")
    assert q2.open == Decimal("99.0")
    assert q2.last is not None and q2.last.price == Decimal("101.00")
    assert q2.update_count == 2

    with pytest.raises(ProtocolError):
        conflator.ingest_json("{not json")

    # Large batch releases the GIL cleanly while Python worker thread runs concurrently.
    batch = [
        json.dumps(
            {
                "type": "Md",
                "timestamp": 1_700_000_010 + i,
                "instrumentId": {"symbol": f"SYNTH/{i % 10}", "marketId": "ROFX"},
                "marketData": {"LA": {"price": f"{100 + i}.25", "size": "1"}},
            }
        )
        for i in range(1_000)
    ]

    ticks = 0
    stop = threading.Event()

    def ticker() -> None:
        nonlocal ticks
        while not stop.is_set():
            ticks += 1
            threading.Event().wait(0.0005)

    worker = threading.Thread(target=ticker)
    worker.start()
    try:
        ingested = conflator.ingest_json_batch(batch)
    finally:
        stop.set()
        worker.join(timeout=2.0)

    assert ingested == 1_000
    assert conflator.total_ingested == 1_002
    assert len(conflator) == 11
    dirty = conflator.drain_dirty()
    assert len(dirty) == 11
    assert conflator.dirty_count == 0
