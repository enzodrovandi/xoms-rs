//! Manual opt-in reMarkets smoke test (`#[ignore]`) and offline dotenv/guard unit tests.
//!
//! Run manually with local `.env` credentials (`XOMS_ENV=REMARKET`):
//! `cargo test -p xoms-core --test remarkets_smoke -- --ignored --nocapture`

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use xoms_core::config::XomsConfig;
use xoms_core::error::ConfigError;
use xoms_core::rest::RestClient;
use xoms_core::types::{InstrumentKind, ParsedSymbol, ProductId};
use xoms_core::ws::{BackoffPolicy, WsClient, WsConfig, WsNotification};

const SMOKE_STREAM_WINDOW: Duration = Duration::from_secs(10);

fn parse_dotenv_lines(content: &str) -> HashMap<String, String> {
    let mut vars = HashMap::new();
    for raw_line in content.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let line = trimmed
            .strip_prefix("export ")
            .map(str::trim_start)
            .unwrap_or(trimmed);
        let Some((raw_key, raw_val)) = line.split_once('=') else {
            continue;
        };
        let key = raw_key.trim();
        if key.is_empty() {
            continue;
        }
        let val = strip_matching_quotes(raw_val.trim());
        vars.insert(key.to_owned(), val.to_owned());
    }
    vars
}

fn strip_matching_quotes(val: &str) -> &str {
    if val.len() >= 2
        && ((val.starts_with('"') && val.ends_with('"'))
            || (val.starts_with('\'') && val.ends_with('\'')))
    {
        return &val[1..val.len() - 1];
    }
    val
}

fn resolve_dotenv_path() -> PathBuf {
    if let Some(explicit) = std::env::var_os("XOMS_DOTENV_PATH") {
        return PathBuf::from(explicit);
    }
    let cwd_env = PathBuf::from(".env");
    if cwd_env.is_file() {
        return cwd_env;
    }
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.env")
}

fn load_smoke_config(dotenv_path: &Path) -> Result<XomsConfig, ConfigError> {
    let file_vars = match std::fs::read_to_string(dotenv_path) {
        Ok(content) => parse_dotenv_lines(&content),
        Err(_) => HashMap::new(),
    };
    XomsConfig::from_lookup(|key| {
        std::env::var(key)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| file_vars.get(key).cloned())
    })
}

fn ensure_remarket_only(config: &XomsConfig) -> Result<(), &'static str> {
    if config.env().is_remarket() {
        Ok(())
    } else {
        Err("smoke test refuses live environments; set XOMS_ENV=REMARKET")
    }
}

fn select_smoke_products(
    explicit_symbols: Option<&str>,
    catalog: &xoms_core::rest::InstrumentCatalog,
) -> Result<Vec<ProductId>, Box<dyn std::error::Error>> {
    if let Some(raw) = explicit_symbols {
        let mut selected = Vec::new();
        for sym in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            selected.push(ParsedSymbol::parse(sym)?.to_product_id());
            if selected.len() == 3 {
                break;
            }
        }
        if !selected.is_empty() {
            return Ok(selected);
        }
    }

    let mut selected = Vec::new();
    for inst in catalog.instruments().iter().take(3) {
        selected.push(ProductId::new(&inst.symbol, inst.market_id.as_str())?);
    }
    Ok(selected)
}

#[test]
fn dotenv_parser_handles_comments_quotes_and_preserves_precedence() {
    let parsed = parse_dotenv_lines(
        r#"
        # Comment line
        export XOMS_ENV="REMARKET"
        XOMS_API_URL='https://api.remarkets.example.test'
        XOMS_WS_URL=wss://api.remarkets.example.test/
        XOMS_USER=synth-smoke-user
        XOMS_PASSWORD="synth-smoke-pass!"
        XOMS_ACCOUNT=
        "#,
    );
    assert_eq!(parsed.get("XOMS_ENV").map(String::as_str), Some("REMARKET"));
    assert_eq!(
        parsed.get("XOMS_API_URL").map(String::as_str),
        Some("https://api.remarkets.example.test")
    );
    assert_eq!(
        parsed.get("XOMS_PASSWORD").map(String::as_str),
        Some("synth-smoke-pass!")
    );
    assert_eq!(parsed.get("XOMS_ACCOUNT").map(String::as_str), Some(""));
}

#[test]
fn smoke_guard_rejects_live_profiles() {
    let creds = xoms_core::config::Credentials::new("synth-u", "synth-p", None).unwrap();
    let live_cfg = XomsConfig::new(
        xoms_core::config::Environment::Live,
        "https://api.broker.example.test",
        "wss://api.broker.example.test/",
        creds.clone(),
    )
    .unwrap();
    assert!(ensure_remarket_only(&live_cfg).is_err());

    let remarket_cfg = XomsConfig::new(
        xoms_core::config::Environment::Remarket,
        "https://api.remarkets.example.test",
        "wss://api.remarkets.example.test/",
        creds,
    )
    .unwrap();
    assert!(ensure_remarket_only(&remarket_cfg).is_ok());
}

#[tokio::test]
#[ignore = "manual opt-in reMarkets smoke test; requires local .env credentials"]
async fn remarkets_rest_and_ws_smoke() -> Result<(), Box<dyn std::error::Error>> {
    let dotenv_path = resolve_dotenv_path();
    let config = load_smoke_config(&dotenv_path)?;
    ensure_remarket_only(&config)?;

    let rest = RestClient::new(config.clone())?;
    let catalog = rest.fetch_catalog().await?;
    assert!(
        !catalog.is_empty(),
        "reMarkets catalog returned zero instruments"
    );

    let byma_count = catalog
        .instruments()
        .iter()
        .filter(|inst| {
            inst.parsed
                .as_ref()
                .is_some_and(|p| matches!(p.kind(), InstrumentKind::Byma { .. }))
        })
        .count();
    let caucion_count = catalog
        .instruments()
        .iter()
        .filter(|inst| {
            inst.parsed
                .as_ref()
                .is_some_and(|p| matches!(p.kind(), InstrumentKind::BymaCaucion(_)))
        })
        .count();

    eprintln!(
        "[remarkets-smoke:rest] env={} total_instruments={} byma={} caucion={}",
        config.env(),
        catalog.len(),
        byma_count,
        caucion_count,
    );

    let explicit_syms = std::env::var("XOMS_SMOKE_SYMBOLS").ok();
    let selected = select_smoke_products(explicit_syms.as_deref(), &catalog)?;
    assert!(
        !selected.is_empty(),
        "no instruments available for WebSocket smoke subscription"
    );

    let ws_cfg = WsConfig {
        backoff: BackoffPolicy {
            max_reconnect_attempts: Some(2),
            ..BackoffPolicy::default()
        },
        ..WsConfig::default()
    };
    let mut ws = WsClient::new(config, ws_cfg, rest.auth().clone())?;
    ws.subscribe_products(selected).await?;
    ws.connect().await?;

    let mut conflator = xoms_core::conflation::Conflator::new();
    let _ = tokio::time::timeout(SMOKE_STREAM_WINDOW, async {
        while let Some(notif) = ws.next_event().await? {
            if let WsNotification::MarketData(msg) = notif {
                conflator.ingest(&msg);
                break;
            }
        }
        Ok::<(), xoms_core::error::WsError>(())
    })
    .await;

    ws.shutdown().await;
    let stats = *ws.stats();
    assert!(
        stats.connections_established >= 1,
        "expected at least one successful WebSocket handshake"
    );
    eprintln!(
        "[remarkets-smoke:ws] connections={} md_frames={} pruned={} conflated_instruments={}",
        stats.connections_established,
        stats.md_frames_processed,
        stats.products_pruned,
        conflator.len(),
    );

    Ok(())
}
