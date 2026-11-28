//! Property-based tests for Stage 2 REST client, auth TTL, and catalog invariants.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use proptest::prelude::*;
use rust_decimal::Decimal;
use url::Url;
use xoms_core::clock::{Clock, FakeClock};
use xoms_core::config::{Credentials, Environment, XomsConfig};
use xoms_core::error::{AuthError, RestError};
use xoms_core::rest::{
    build_endpoint_url, AuthManager, HttpFuture, HttpRequest, HttpResponse, HttpTransport,
    HttpTransportError, InstrumentCatalog, DEFAULT_TOKEN_TTL,
};
use xoms_core::types::Settlement;

#[derive(Debug, Clone, Copy)]
enum AuthAction {
    GetToken,
    ForceRefresh,
    Invalidate,
}

fn arb_auth_action() -> impl Strategy<Value = AuthAction> {
    prop_oneof![
        Just(AuthAction::GetToken),
        Just(AuthAction::ForceRefresh),
        Just(AuthAction::Invalidate),
    ]
}

fn arb_secret_string() -> impl Strategy<Value = String> {
    "[A-Za-z0-9_!@#$%^&*]{8,24}".prop_map(|suffix| format!("sec_{suffix}"))
}

fn arb_decimal() -> impl Strategy<Value = Decimal> {
    (1i64..=5_000_000i64, 0u32..=6u32).prop_map(|(m, s)| Decimal::new(m, s))
}

struct CountingTokenTransport {
    calls: AtomicUsize,
}

impl CountingTokenTransport {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl HttpTransport for CountingTokenTransport {
    fn send<'a>(&'a self, _request: HttpRequest) -> HttpFuture<'a> {
        let gen = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move {
            Ok::<HttpResponse, HttpTransportError>(HttpResponse::new(
                200,
                [("X-Auth-Token", format!("tok-gen-{gen}"))],
                Vec::new(),
            ))
        })
    }
}

fn synthetic_config(user: &str, pass: &str) -> XomsConfig {
    let creds = Credentials::new(user, pass, None).unwrap();
    XomsConfig::new(
        Environment::Remarket,
        "https://api.remarkets.example.test",
        "wss://api.remarkets.example.test/",
        creds,
    )
    .unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn auth_token_lifecycle_transitions_match_clock_and_ttl(
        steps in prop::collection::vec((0u64..=3600u64, arb_auth_action()), 1..=25),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();

        rt.block_on(async move {
            let clock = Arc::new(FakeClock::new(
                "2026-06-01T12:00:00Z".parse::<Timestamp>().unwrap(),
            ));
            let transport = Arc::new(CountingTokenTransport::new());
            let auth = AuthManager::new(
                synthetic_config("synth-prop-user", "synth-prop-pass!"),
                transport.clone(),
                clock.clone(),
            );

            let mut expected_expiry: Option<Duration> = None;
            let mut expected_gen: usize = 0;

            for (advance_secs, action) in steps {
                clock.advance(Duration::from_secs(advance_secs));
                let now = clock.now_monotonic();

                match action {
                    AuthAction::GetToken => {
                        let was_valid = expected_expiry.is_some_and(|exp| now < exp);
                        let tok = auth.get_token().await.unwrap();
                        if !was_valid {
                            expected_gen += 1;
                            expected_expiry = Some(now + DEFAULT_TOKEN_TTL);
                        }
                        assert_eq!(tok.expose_secret(), format!("tok-gen-{expected_gen}"));
                        assert_eq!(transport.call_count(), expected_gen);
                    }
                    AuthAction::ForceRefresh => {
                        let tok = auth.force_refresh().await.unwrap();
                        expected_gen += 1;
                        expected_expiry = Some(now + DEFAULT_TOKEN_TTL);
                        assert_eq!(tok.expose_secret(), format!("tok-gen-{expected_gen}"));
                        assert_eq!(transport.call_count(), expected_gen);
                    }
                    AuthAction::Invalidate => {
                        auth.invalidate().await;
                        expected_expiry = None;
                        assert!(!auth.is_valid().await);
                    }
                }
            }
        });
    }

    #[test]
    fn rest_and_auth_types_never_leak_secrets(
        user in arb_secret_string(),
        pass in arb_secret_string(),
        token in arb_secret_string(),
        body in arb_secret_string(),
    ) {
        let cfg = synthetic_config(&user, &pass);
        let clock = Arc::new(FakeClock::new(
            "2026-06-01T12:00:00Z".parse::<Timestamp>().unwrap(),
        ));
        let transport = Arc::new(CountingTokenTransport::new());
        let auth = AuthManager::new(cfg, transport, clock);

        let url = Url::parse("https://api.remarkets.example.test/auth/getToken").unwrap();
        let req = HttpRequest::post(url)
            .with_header("X-Username", &user)
            .with_header("X-Password", &pass)
            .with_header("X-Auth-Token", &token);
        let resp = HttpResponse::new(
            200,
            [("X-Auth-Token", token.as_str())],
            body.as_bytes().to_vec(),
        );
        let auth_err = AuthError::Unauthorized;
        let rest_err = RestError::HttpStatus {
            path: "/rest/instruments/all".to_owned(),
            status: 401,
        };

        let rendered = format!(
            "{req:?} | {resp:?} | {auth:?} | {auth_err:?} | {auth_err} | {rest_err:?} | {rest_err}"
        );
        for secret in [&user, &pass, &token, &body] {
            prop_assert!(!rendered.contains(secret.as_str()));
        }
    }

    #[test]
    fn catalog_parser_never_panics_on_arbitrary_utf8(input in ".*") {
        let _ = InstrumentCatalog::parse_json_str(&input);
    }

    #[test]
    fn catalog_preserves_decimal_fields_and_byma_settlement_isolation(
        min_inc in prop::option::of(arb_decimal()),
        tick_size in prop::option::of(arb_decimal()),
        mult in prop::option::of(arb_decimal()),
        has_ci in any::<bool>(),
        has_24h in any::<bool>(),
        has_48h in any::<bool>(),
    ) {
        let fmt_opt_dec = |opt: Option<Decimal>| -> String {
            match opt {
                Some(d) => format!(r#""{d}""#),
                None => "null".to_owned(),
            }
        };

        let mut items = vec![format!(
            r#"{{"instrumentId":{{"symbol":"SYNFUT/MAR26","marketId":"ROFX"}},"minPriceIncrement":{},"tickSize":{},"contractMultiplier":{}}}"#,
            fmt_opt_dec(min_inc),
            fmt_opt_dec(tick_size),
            fmt_opt_dec(mult),
        )];

        if has_ci {
            items.push(r#"{"instrumentId":{"symbol":"MERV - XMEV - SYNA - CI","marketId":"ROFX"}}"#.to_owned());
        }
        if has_24h {
            items.push(r#"{"instrumentId":{"symbol":"MERV - XMEV - SYNA - 24hs","marketId":"ROFX"}}"#.to_owned());
        }
        if has_48h {
            items.push(r#"{"instrumentId":{"symbol":"MERV - XMEV - SYNA - 48hs","marketId":"ROFX"}}"#.to_owned());
        }

        let payload = format!(r#"{{"instruments":[{}]}}"#, items.join(","));
        let catalog = InstrumentCatalog::parse_json_str(&payload).unwrap();

        let fut = catalog.get("SYNFUT/MAR26").unwrap();
        prop_assert_eq!(fut.min_price_increment, min_inc);
        prop_assert_eq!(fut.tick_size, tick_size);
        prop_assert_eq!(fut.contract_multiplier, mult);

        let byma = catalog.byma_settlements("SYNA");
        prop_assert_eq!(byma.get(Settlement::Ci).is_some(), has_ci);
        prop_assert_eq!(byma.get(Settlement::T24h).is_some(), has_24h);
        prop_assert_eq!(byma.get(Settlement::T48h).is_some(), has_48h);
    }

    #[test]
    fn build_endpoint_url_preserves_https_host_port_and_base_prefix(
        sub in "[a-z]{3,10}",
        port in 1u16..=65535u16,
        prefix in "[a-z0-9]{1,8}",
        endpoint in "[a-z0-9/_-]{1,20}",
    ) {
        let base_str = format!("https://{sub}.broker.example.test:{port}/{prefix}");
        let base = Url::parse(&base_str).unwrap();
        let path = format!("/{}", endpoint.trim_start_matches('/'));
        prop_assume!(!path.starts_with("//") && !path.contains("://"));

        let joined = build_endpoint_url(&base, &path).unwrap();
        prop_assert_eq!(joined.scheme(), "https");
        prop_assert_eq!(joined.port(), Some(port));
        prop_assert!(joined.username().is_empty());
        prop_assert!(joined.password().is_none());
        let expected_prefix = format!("/{prefix}");
        prop_assert!(joined.path().starts_with(&expected_prefix));
    }
}
