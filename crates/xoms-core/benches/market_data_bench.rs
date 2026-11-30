//! Criterion micro-benchmarks for `xoms-core` parsing, serialization, conflation, and journal
//! hot paths.
//!
//! All fixtures are 100% synthetic.

use std::hint::black_box;
use std::num::NonZeroUsize;

use jiff::Timestamp;

use criterion::{criterion_group, criterion_main, BatchSize, Criterion, Throughput};

use xoms_core::conflation::Conflator;
use xoms_core::journal::Journal;
use xoms_core::protocol::md::MarketDataMessage;
use xoms_core::protocol::smd::SubscribeMarketData;
use xoms_core::rest::InstrumentCatalog;
use xoms_core::types::{ParsedSymbol, ProductId};

const SYNTH_MD_OBJECT: &str = r#"{
    "type": "Md",
    "timestamp": 1700000000123,
    "instrumentId": { "symbol": "MERV - XMEV - SYNA - 24hs", "marketId": "ROFX" },
    "marketData": {
        "BI": [{ "price": 100.50, "size": 25 }, { "price": 100.25, "size": 50 }],
        "OF": [{ "price": 101.00, "size": 15 }, { "price": 101.25, "size": 30 }],
        "LA": { "price": 100.75, "size": 5, "date": 1700000000100 },
        "OP": 99.50,
        "CL": 99.00,
        "SE": 99.25,
        "OI": 125000,
        "EV": 850000,
        "HI": 101.50,
        "LO": 99.25
    }
}"#;

const SYNTH_MD_LEGACY: &str = r#"{
    "type": "Md",
    "timestamp": "2026-06-01T14:30:00.250Z",
    "instrumentId": { "symbol": "SYNFUT/MAR26", "marketId": "ROFX" },
    "entries": [
        { "entry": "BI", "price": 1250.5, "size": 10 },
        { "entry": "OF", "price": 1251.0, "size": 8 },
        { "entry": "LA", "price": 1250.75, "size": 2 },
        { "entry": "OP", "price": 1245.0 },
        { "entry": "CL", "price": 1242.5 }
    ]
}"#;

fn build_synthetic_catalog_json(count: usize) -> String {
    let mut items = Vec::with_capacity(count);
    for idx in 0..count {
        let symbol = match idx % 4 {
            0 => format!("SYNFUT/M{idx:03}"),
            1 => format!("MERV - XMEV - SYN{idx:02} - 24hs"),
            2 => format!("MERV - XMEV - SYN{idx:02} - CI"),
            _ => format!("MERV - XMEV - PESOS - {}D", (idx % 30) + 1),
        };
        items.push(format!(
            concat!(
                r#"{{"instrumentId":{{"symbol":"{sym}","marketId":"ROFX"}},"#,
                r#""segment":{{"marketSegmentId":"DDA"}},"cfiCode":"EXXXXX","currency":"ARS","#,
                r#""maturityDate":"2026-12-31","minPriceIncrement":"0.05","tickSize":"0.05","#,
                r#""minTradeVol":"1","contractMultiplier":"1"}}"#
            ),
            sym = symbol
        ));
    }
    format!("[{}]", items.join(","))
}

fn build_synthetic_md_burst(frames: usize, symbols: usize) -> Vec<MarketDataMessage> {
    let mut out = Vec::with_capacity(frames);
    for i in 0..frames {
        let sym_idx = i % symbols;
        let payload = format!(
            r#"{{"type":"Md","timestamp":{},"instrumentId":{{"symbol":"SYNTH/{sym_idx}","marketId":"ROFX"}},"marketData":{{"BI":[{{"price":{},"size":10}}],"LA":{{"price":{},"size":2}}}}}}"#,
            1_700_000_000 + i,
            100 + (i % 50),
            100 + (i % 50),
        );
        out.push(MarketDataMessage::from_json(&payload).expect("valid synthetic Md"));
    }
    out
}

fn bench_parse_md(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_md");
    group.bench_function("parse_md_object", |b| {
        b.iter(|| MarketDataMessage::from_json(black_box(SYNTH_MD_OBJECT)).unwrap());
    });
    group.bench_function("parse_md_legacy_entries", |b| {
        b.iter(|| MarketDataMessage::from_json(black_box(SYNTH_MD_LEGACY)).unwrap());
    });
    group.finish();
}

fn bench_parse_symbol(c: &mut Criterion) {
    let symbols = [
        "SYNFUT/MAR26",
        "MERV - XMEV - SYNA - 24hs",
        "MERV - XMEV - PESOS - 7D",
        "DLR/SPOT",
    ];
    c.bench_function("parse_symbol_4_variants", |b| {
        b.iter(|| {
            for sym in &symbols {
                let _ = black_box(ParsedSymbol::parse(black_box(sym)).unwrap());
            }
        });
    });
}

fn bench_build_smd(c: &mut Criterion) {
    let products: Vec<ProductId> = (0..50)
        .map(|i| ProductId::rofx(format!("SYNFUT/M{i:02}")).unwrap())
        .collect();
    c.bench_function("build_smd_50_symbols", |b| {
        b.iter(|| {
            let frames = SubscribeMarketData::for_products(black_box(products.clone())).unwrap();
            for frame in &frames {
                black_box(frame.to_json().unwrap());
            }
        });
    });
}

fn bench_conflator_burst(c: &mut Criterion) {
    let burst = build_synthetic_md_burst(1_000, 50);
    let mut group = c.benchmark_group("conflation");
    group.throughput(Throughput::Elements(burst.len() as u64));
    group.bench_function("conflator_burst_1000_frames_50_symbols", |b| {
        b.iter_batched(
            Conflator::new,
            |mut conflator| {
                for msg in &burst {
                    conflator.ingest(black_box(msg));
                }
                black_box(conflator.drain_dirty())
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

fn bench_journal_burst(c: &mut Criterion) {
    let burst = build_synthetic_md_burst(1_000, 50);
    let capacity = NonZeroUsize::new(burst.len()).unwrap();
    let received_at = Timestamp::from_second(1_700_000_000).unwrap();
    let mut group = c.benchmark_group("journal");
    group.throughput(Throughput::Elements(burst.len() as u64));
    group.bench_function("journal_burst_1000_frames_50_symbols", |b| {
        b.iter_batched(
            || Journal::new(capacity),
            |mut journal| {
                for msg in &burst {
                    journal.ingest(black_box(msg), received_at).unwrap();
                }
                black_box(journal.drain(capacity))
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

fn bench_parse_catalog(c: &mut Criterion) {
    let payload = build_synthetic_catalog_json(200);
    let mut group = c.benchmark_group("catalog");
    group.throughput(Throughput::Elements(200));
    group.bench_function("parse_catalog_200_instruments", |b| {
        b.iter(|| InstrumentCatalog::parse_json_str(black_box(&payload)).unwrap());
    });
    group.finish();
}

criterion_group!(
    benches,
    bench_parse_md,
    bench_parse_symbol,
    bench_build_smd,
    bench_conflator_burst,
    bench_journal_burst,
    bench_parse_catalog
);
criterion_main!(benches);
