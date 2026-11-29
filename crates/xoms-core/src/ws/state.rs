//! Pure Sans-I/O WebSocket state machine (`event -> commands + notifications`).

use std::collections::{BTreeSet, HashSet};
use std::fmt;
use std::time::Duration;

use crate::config::AuthToken;
use crate::error::{AuthError, ProtocolError, WsError};
use crate::protocol::error_frame::{parse_inbound_frame, InboundFrame, ProtocolErrorFrame};
use crate::protocol::md::MarketDataMessage;
use crate::protocol::smd::SubscribeMarketData;
use crate::types::{is_index_symbol, MdEntry, ProductId, INDEX_MD_ENTRIES, STANDARD_MD_ENTRIES};
use crate::ws::config::{DeterministicRng, WsConfig};
use crate::ws::transport::WsTransportError;

/// Terminal failure reasons for [`WsState::Failed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsFailureReason {
    /// REST `/auth/getToken` rejected credentials with HTTP 401 (fail-fast, no retry loop).
    AuthUnauthorized,
    /// Reconnect attempt budget was exhausted.
    ReconnectExhausted {
        /// Number of backoff attempts made before failing.
        attempts: u32,
    },
}

/// Current lifecycle state of the Sans-I/O [`WsEngine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsState {
    /// Initial idle state before `WsEvent::Start`.
    Disconnected,
    /// Waiting for an authentication token from [`crate::rest::AuthManager`].
    Authenticating,
    /// Establishing a WebSocket connection using an acquired [`AuthToken`].
    Connecting,
    /// Active WebSocket session receiving and dispatching frames.
    Connected,
    /// Waiting for backoff delay before attempting to reconnect.
    BackoffWaiting {
        /// Zero-based reconnect attempt index.
        attempt: u32,
        /// Scheduled sleep delay.
        delay: Duration,
    },
    /// Terminal non-recoverable failure state.
    Failed(WsFailureReason),
    /// Cleanly shut down by caller request.
    Closed,
}

/// Input events fed into [`WsEngine::handle_event`].
#[derive(Debug, Clone)]
pub enum WsEvent {
    /// Start connecting from `Disconnected`.
    Start,
    /// Register or add products to the active subscription set.
    Subscribe(Vec<ProductId>),
    /// Auth token retrieval succeeded.
    AuthSucceeded(AuthToken),
    /// Auth token retrieval failed.
    AuthFailed(AuthError),
    /// Underlying WebSocket transport handshake succeeded.
    Connected,
    /// Underlying WebSocket transport handshake failed.
    ConnectFailed(WsTransportError),
    /// An inbound UTF-8 text frame arrived from the server.
    FrameReceived(String),
    /// Active WebSocket connection dropped or errored.
    Disconnected {
        /// Redacted transport failure reason.
        reason: WsTransportError,
    },
    /// Backoff sleep completed; ready to re-authenticate and reconnect.
    BackoffElapsed,
    /// Periodic timer tick for heartbeat pings and idle-timeout enforcement.
    Tick,
    /// Graceful client-initiated shutdown.
    Shutdown,
}

/// Outbound side-effect commands emitted by [`WsEngine::handle_event`].
#[derive(Debug, Clone)]
pub enum WsCommand {
    /// Request a valid (possibly cached) [`AuthToken`] from `AuthManager`.
    AcquireAuthToken,
    /// Invalidate a rejected token if unchanged and fetch a fresh [`AuthToken`].
    InvalidateAndRefreshAuth {
        /// Token rejected by a WS 401 upgrade response.
        rejected: AuthToken,
    },
    /// Open a WebSocket connection using `token`.
    Connect {
        /// Redacted auth token for the `X-Auth-Token` upgrade header.
        token: AuthToken,
    },
    /// Send a UTF-8 JSON payload (e.g. `smd`) over the active WebSocket.
    SendText(String),
    /// Send a WebSocket `Ping` frame to verify liveness.
    SendPing,
    /// Close any open WebSocket connection.
    CloseConnection,
    /// Wait for `delay` before emitting [`WsEvent::BackoffElapsed`].
    ScheduleReconnect {
        /// Deterministic jittered backoff delay.
        delay: Duration,
        /// Zero-based reconnect attempt index.
        attempt: u32,
    },
}

/// High-level notifications emitted by [`WsEngine::handle_event`] for callers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsNotification {
    /// WebSocket session became active and initial subscriptions were dispatched.
    Connected,
    /// Active session disconnected and entered reconnect backoff (or terminal failure).
    Disconnected {
        /// Redacted transport disconnect reason.
        reason: WsTransportError,
    },
    /// Validated inbound `Md` message.
    MarketData(Box<MarketDataMessage>),
    /// Server reported a missing/unlisted product; pruned from active batches without dropping WS.
    ProductPruned {
        /// Missing product extracted from `Product <SYM>:<MKT> don't exist`.
        product: ProductId,
        /// Server description text.
        reason: String,
    },
    /// Server error frame without a recognizable missing-product identifier.
    ServerError(ProtocolErrorFrame),
    /// Inbound frame failed JSON or protocol decoding (session remains open).
    MalformedFrame(ProtocolError),
    /// Engine entered a terminal [`WsState::Failed`] state.
    FatalError(WsError),
    /// Engine completed graceful shutdown.
    Closed,
}

/// Output produced by a single [`WsEngine::handle_event`] transition.
#[derive(Debug, Clone, Default)]
pub struct WsStepOutput {
    /// Ordered I/O commands for the runtime driver to execute.
    pub commands: Vec<WsCommand>,
    /// Ordered notifications for downstream consumers.
    pub notifications: Vec<WsNotification>,
}

/// Cumulative counters tracked by [`WsEngine`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WsStats {
    /// Total successful WebSocket handshakes completed.
    pub connections_established: u64,
    /// Total reconnect backoff timers scheduled.
    pub reconnects_scheduled: u64,
    /// Total text frames processed by the engine.
    pub frames_received: u64,
    /// Total valid `Md` frames decoded.
    pub md_frames_processed: u64,
    /// Total malformed inbound text frames ignored safely.
    pub malformed_frames: u64,
    /// Total distinct products pruned due to missing-product server errors.
    pub products_pruned: u64,
    /// Total outbound `smd` subscription frames emitted.
    pub batches_sent: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ActiveBatch {
    entries: Vec<MdEntry>,
    products: Vec<ProductId>,
}

/// Pure Sans-I/O WebSocket engine managing subscription batching, anti-batch-poisoning,
/// reconnect backoff, token refresh coordination, and heartbeats.
pub struct WsEngine {
    config: WsConfig,
    state: WsState,
    rng: DeterministicRng,
    requested_products: Vec<ProductId>,
    requested_set: HashSet<ProductId>,
    pruned_products: BTreeSet<ProductId>,
    active_batches: Vec<ActiveBatch>,
    current_token: Option<AuthToken>,
    ws_auth_retried: bool,
    reconnect_attempt: u32,
    connected_at: Option<Duration>,
    last_activity_at: Option<Duration>,
    last_ping_sent_at: Option<Duration>,
    stats: WsStats,
}

impl WsEngine {
    /// Constructs a validated [`WsEngine`].
    ///
    /// # Errors
    ///
    /// Returns [`WsError::Config`] if `config` fails validation.
    pub fn new(config: WsConfig) -> Result<Self, WsError> {
        config.validate()?;
        let seed = config.jitter_seed;
        Ok(Self {
            config,
            state: WsState::Disconnected,
            rng: DeterministicRng::new(seed),
            requested_products: Vec::new(),
            requested_set: HashSet::new(),
            pruned_products: BTreeSet::new(),
            active_batches: Vec::new(),
            current_token: None,
            ws_auth_retried: false,
            reconnect_attempt: 0,
            connected_at: None,
            last_activity_at: None,
            last_ping_sent_at: None,
            stats: WsStats::default(),
        })
    }

    /// Returns the validated engine configuration.
    #[must_use]
    pub fn config(&self) -> &WsConfig {
        &self.config
    }

    /// Returns the current lifecycle state.
    #[must_use]
    pub fn state(&self) -> &WsState {
        &self.state
    }

    pub(crate) fn current_token(&self) -> Option<&AuthToken> {
        self.current_token.as_ref()
    }

    /// Returns all requested products in insertion order.
    #[must_use]
    pub fn requested_products(&self) -> &[ProductId] {
        &self.requested_products
    }

    /// Returns products pruned after `Product ... don't exist` server errors.
    #[must_use]
    pub fn pruned_products(&self) -> &BTreeSet<ProductId> {
        &self.pruned_products
    }

    /// Returns cumulative engine counters.
    #[must_use]
    pub fn stats(&self) -> &WsStats {
        &self.stats
    }

    /// Updates activity timestamp when non-text WebSocket control frames (`Ping`/`Pong`) arrive.
    pub fn record_transport_activity(&mut self, now_monotonic: Duration) {
        if self.state == WsState::Connected {
            self.last_activity_at = Some(now_monotonic);
        }
    }

    /// Returns the remaining duration until the next heartbeat ping or idle-timeout check,
    /// or `None` when not in [`WsState::Connected`].
    #[must_use]
    pub fn next_timer_delay(&self, now_monotonic: Duration) -> Option<Duration> {
        if self.state != WsState::Connected {
            return None;
        }
        let last_activity = self
            .last_activity_at
            .or(self.connected_at)
            .unwrap_or(now_monotonic);
        let idle_deadline = last_activity.saturating_add(self.config.idle_timeout);
        let ping_anchor = self
            .last_ping_sent_at
            .map_or(last_activity, |ping_at| ping_at.max(last_activity));
        let ping_deadline = ping_anchor.saturating_add(self.config.heartbeat_interval);
        let next_deadline = idle_deadline.min(ping_deadline);
        Some(next_deadline.saturating_sub(now_monotonic))
    }

    /// Applies one [`WsEvent`] at monotonic timestamp `now_monotonic` and returns commands + notifications.
    pub fn handle_event(&mut self, event: WsEvent, now_monotonic: Duration) -> WsStepOutput {
        let mut output = WsStepOutput::default();

        if matches!(self.state, WsState::Closed | WsState::Failed(_)) {
            return output;
        }

        match event {
            WsEvent::Start => {
                if self.state == WsState::Disconnected {
                    self.state = WsState::Authenticating;
                    self.ws_auth_retried = false;
                    output.commands.push(WsCommand::AcquireAuthToken);
                }
            }
            WsEvent::Subscribe(products) => {
                self.handle_subscribe(products, &mut output);
            }
            WsEvent::AuthSucceeded(token) => {
                if self.state == WsState::Authenticating {
                    self.current_token = Some(token.clone());
                    self.state = WsState::Connecting;
                    output.commands.push(WsCommand::Connect { token });
                }
            }
            WsEvent::AuthFailed(auth_err) => {
                if self.state == WsState::Authenticating {
                    if auth_err == AuthError::Unauthorized {
                        self.current_token = None;
                        self.state = WsState::Failed(WsFailureReason::AuthUnauthorized);
                        output
                            .notifications
                            .push(WsNotification::FatalError(WsError::Auth(
                                AuthError::Unauthorized,
                            )));
                    } else {
                        self.schedule_reconnect(&mut output);
                    }
                }
            }
            WsEvent::Connected => {
                if self.state == WsState::Connecting {
                    self.state = WsState::Connected;
                    self.connected_at = Some(now_monotonic);
                    self.last_activity_at = Some(now_monotonic);
                    self.last_ping_sent_at = None;
                    self.ws_auth_retried = false;
                    self.stats.connections_established =
                        self.stats.connections_established.saturating_add(1);
                    self.rebuild_and_emit_batches(&mut output);
                    output.notifications.push(WsNotification::Connected);
                }
            }
            WsEvent::ConnectFailed(reason) => {
                if self.state == WsState::Connecting {
                    if reason == WsTransportError::Unauthorized && !self.ws_auth_retried {
                        self.ws_auth_retried = true;
                        self.state = WsState::Authenticating;
                        if let Some(rejected) = self.current_token.take() {
                            output
                                .commands
                                .push(WsCommand::InvalidateAndRefreshAuth { rejected });
                        } else {
                            output.commands.push(WsCommand::AcquireAuthToken);
                        }
                        return output;
                    }
                    self.current_token = None;
                    self.schedule_reconnect(&mut output);
                }
            }
            WsEvent::FrameReceived(payload) => {
                if self.state == WsState::Connected {
                    self.handle_frame_received(&payload, now_monotonic, &mut output);
                }
            }
            WsEvent::Disconnected { reason } => {
                if self.state == WsState::Connected {
                    self.on_session_ended(now_monotonic);
                    output
                        .notifications
                        .push(WsNotification::Disconnected { reason });
                    self.schedule_reconnect(&mut output);
                }
            }
            WsEvent::BackoffElapsed => {
                if matches!(self.state, WsState::BackoffWaiting { .. }) {
                    self.state = WsState::Authenticating;
                    self.ws_auth_retried = false;
                    output.commands.push(WsCommand::AcquireAuthToken);
                }
            }
            WsEvent::Tick => {
                if self.state == WsState::Connected {
                    self.handle_tick(now_monotonic, &mut output);
                }
            }
            WsEvent::Shutdown => {
                if matches!(self.state, WsState::Connected | WsState::Connecting) {
                    output.commands.push(WsCommand::CloseConnection);
                }
                self.state = WsState::Closed;
                self.connected_at = None;
                self.last_activity_at = None;
                self.last_ping_sent_at = None;
                self.active_batches.clear();
                self.current_token = None;
                output.notifications.push(WsNotification::Closed);
            }
        }

        output
    }

    fn handle_subscribe(&mut self, products: Vec<ProductId>, output: &mut WsStepOutput) {
        let mut to_send = Vec::new();
        for product in products {
            let was_pruned = self.pruned_products.remove(&product);
            let is_new = self.requested_set.insert(product.clone());
            if is_new {
                self.requested_products.push(product.clone());
            }
            if is_new || was_pruned {
                to_send.push(product);
            }
        }

        if self.state == WsState::Connected && !to_send.is_empty() {
            let new_batches = build_batches(&to_send, &self.config);
            for batch in new_batches {
                self.emit_batch(&batch, output);
                self.active_batches.push(batch);
            }
        }
    }

    fn rebuild_and_emit_batches(&mut self, output: &mut WsStepOutput) {
        self.active_batches.clear();
        let active_products: Vec<ProductId> = self
            .requested_products
            .iter()
            .filter(|p| !self.pruned_products.contains(p))
            .cloned()
            .collect();
        if active_products.is_empty() {
            return;
        }
        let batches = build_batches(&active_products, &self.config);
        for batch in batches {
            self.emit_batch(&batch, output);
            self.active_batches.push(batch);
        }
    }

    fn emit_batch(&mut self, batch: &ActiveBatch, output: &mut WsStepOutput) {
        if let Ok(smd) = SubscribeMarketData::new(
            batch.products.clone(),
            batch.entries.clone(),
            self.config.subscription_level,
            self.config.subscription_depth,
        ) {
            if let Ok(json) = smd.to_json() {
                self.stats.batches_sent = self.stats.batches_sent.saturating_add(1);
                output.commands.push(WsCommand::SendText(json));
            }
        }
    }

    fn handle_frame_received(
        &mut self,
        payload: &str,
        now_monotonic: Duration,
        output: &mut WsStepOutput,
    ) {
        self.last_activity_at = Some(now_monotonic);
        self.stats.frames_received = self.stats.frames_received.saturating_add(1);

        match parse_inbound_frame(payload) {
            Ok(InboundFrame::MarketData(msg)) => {
                self.stats.md_frames_processed = self.stats.md_frames_processed.saturating_add(1);
                output.notifications.push(WsNotification::MarketData(msg));
            }
            Ok(InboundFrame::Error(err_frame)) => {
                if let Some(bad) = err_frame
                    .missing_product
                    .as_ref()
                    .filter(|product| self.requested_set.contains(*product))
                {
                    let bad = bad.clone();
                    self.prune_missing_product(&bad, &err_frame.description, output);
                } else {
                    output
                        .notifications
                        .push(WsNotification::ServerError(err_frame));
                }
            }
            Ok(InboundFrame::Unknown { .. }) => {}
            Err(err) => {
                self.stats.malformed_frames = self.stats.malformed_frames.saturating_add(1);
                output
                    .notifications
                    .push(WsNotification::MalformedFrame(err));
            }
        }
    }

    fn prune_missing_product(
        &mut self,
        bad: &ProductId,
        description: &str,
        output: &mut WsStepOutput,
    ) {
        if self.pruned_products.insert(bad.clone()) {
            self.stats.products_pruned = self.stats.products_pruned.saturating_add(1);
        }

        let mut batches_to_resend = Vec::new();
        let mut retained_batches = Vec::with_capacity(self.active_batches.len());

        for mut batch in std::mem::take(&mut self.active_batches) {
            let before_len = batch.products.len();
            batch.products.retain(|p| p != bad);
            let removed = batch.products.len() < before_len;
            if !batch.products.is_empty() {
                if removed {
                    batches_to_resend.push(batch.clone());
                }
                retained_batches.push(batch);
            }
        }
        self.active_batches = retained_batches;

        for batch in &batches_to_resend {
            self.emit_batch(batch, output);
        }

        output.notifications.push(WsNotification::ProductPruned {
            product: bad.clone(),
            reason: description.to_owned(),
        });
    }

    fn handle_tick(&mut self, now_monotonic: Duration, output: &mut WsStepOutput) {
        let last_activity = self
            .last_activity_at
            .or(self.connected_at)
            .unwrap_or(now_monotonic);
        if now_monotonic.saturating_sub(last_activity) >= self.config.idle_timeout {
            self.on_session_ended(now_monotonic);
            output.commands.push(WsCommand::CloseConnection);
            output.notifications.push(WsNotification::Disconnected {
                reason: WsTransportError::IdleTimeout,
            });
            self.schedule_reconnect(output);
            return;
        }

        let ping_anchor = self
            .last_ping_sent_at
            .map_or(last_activity, |ping_at| ping_at.max(last_activity));
        if now_monotonic.saturating_sub(ping_anchor) >= self.config.heartbeat_interval {
            self.last_ping_sent_at = Some(now_monotonic);
            output.commands.push(WsCommand::SendPing);
        }
    }

    fn on_session_ended(&mut self, now_monotonic: Duration) {
        if self.connected_at.is_some_and(|start| {
            now_monotonic.saturating_sub(start) >= self.config.healthy_session_threshold
        }) {
            self.reconnect_attempt = 0;
        }
        self.connected_at = None;
        self.last_ping_sent_at = None;
        self.active_batches.clear();
    }

    fn schedule_reconnect(&mut self, output: &mut WsStepOutput) {
        if let Some(max_attempts) = self.config.backoff.max_reconnect_attempts {
            if self.reconnect_attempt >= max_attempts {
                let attempts = self.reconnect_attempt;
                self.state = WsState::Failed(WsFailureReason::ReconnectExhausted { attempts });
                output.notifications.push(WsNotification::FatalError(
                    WsError::ReconnectExhausted { attempts },
                ));
                return;
            }
        }

        let attempt = self.reconnect_attempt;
        let delay = self
            .config
            .backoff
            .delay_for_attempt(attempt, &mut self.rng);
        self.reconnect_attempt = self.reconnect_attempt.saturating_add(1);
        self.stats.reconnects_scheduled = self.stats.reconnects_scheduled.saturating_add(1);
        self.state = WsState::BackoffWaiting { attempt, delay };
        output
            .commands
            .push(WsCommand::ScheduleReconnect { delay, attempt });
    }
}

impl fmt::Debug for WsEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WsEngine")
            .field("state", &self.state)
            .field("requested_count", &self.requested_products.len())
            .field("pruned_count", &self.pruned_products.len())
            .field("active_batch_count", &self.active_batches.len())
            .field("has_token", &self.current_token.is_some())
            .field("reconnect_attempt", &self.reconnect_attempt)
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

fn build_batches(products: &[ProductId], config: &WsConfig) -> Vec<ActiveBatch> {
    let mut standard = Vec::new();
    let mut index = Vec::new();
    for product in products {
        if is_index_symbol(&product.symbol) {
            index.push(product.clone());
        } else {
            standard.push(product.clone());
        }
    }

    let standard_entries = config
        .subscription_entries
        .clone()
        .unwrap_or_else(|| STANDARD_MD_ENTRIES.to_vec());

    let mut batches = Vec::new();
    for chunk in standard.chunks(config.max_symbols_per_batch) {
        batches.push(ActiveBatch {
            entries: standard_entries.clone(),
            products: chunk.to_vec(),
        });
    }
    for chunk in index.chunks(config.max_symbols_per_batch) {
        batches.push(ActiveBatch {
            entries: INDEX_MD_ENTRIES.to_vec(),
            products: chunk.to_vec(),
        });
    }
    batches
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ws::config::BackoffPolicy;

    fn tok(s: &str) -> AuthToken {
        AuthToken::new(s).unwrap()
    }

    #[test]
    fn splits_batches_and_prunes_missing_product_without_dropping_connection() {
        let cfg = WsConfig {
            max_symbols_per_batch: 2,
            ..WsConfig::default()
        };
        let mut engine = WsEngine::new(cfg).unwrap();

        let p_a = ProductId::rofx("SYNA").unwrap();
        let p_bad = ProductId::rofx("MERV - XMEV - SYNBAD - 24hs").unwrap();
        let p_b = ProductId::rofx("SYNB").unwrap();
        let p_idx = ProductId::rofx("DLR/SPOT").unwrap();

        engine.handle_event(
            WsEvent::Subscribe(vec![p_a.clone(), p_bad.clone(), p_b.clone(), p_idx.clone()]),
            Duration::ZERO,
        );
        let step1 = engine.handle_event(WsEvent::Start, Duration::ZERO);
        assert!(matches!(
            step1.commands.as_slice(),
            [WsCommand::AcquireAuthToken]
        ));

        let step2 = engine.handle_event(WsEvent::AuthSucceeded(tok("tok-1")), Duration::ZERO);
        assert!(matches!(
            step2.commands.as_slice(),
            [WsCommand::Connect { token }] if token.expose_secret() == "tok-1"
        ));

        let step3 = engine.handle_event(WsEvent::Connected, Duration::from_secs(1));
        assert_eq!(step3.notifications, vec![WsNotification::Connected]);
        // 3 standard products with batch size 2 -> 2 standard batches + 1 index batch = 3 smd frames.
        assert_eq!(step3.commands.len(), 3);
        let sent_texts: Vec<&str> = step3
            .commands
            .iter()
            .filter_map(|c| match c {
                WsCommand::SendText(s) => Some(s.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(sent_texts.len(), 3);
        assert!(sent_texts[0].contains("SYNA"));
        assert!(sent_texts[0].contains("SYNBAD"));
        assert!(sent_texts[1].contains("SYNB"));
        assert!(sent_texts[2].contains("DLR/SPOT"));
        assert!(sent_texts[2].contains(r#""IV""#));

        // Poisoning error for SYNBAD must prune SYNBAD, resend [SYNA], and keep connection open.
        let err_payload = r#"{"status":"ERROR","description":"Product MERV - XMEV - SYNBAD - 24hs:ROFX doesn't exist"}"#;
        let step4 = engine.handle_event(
            WsEvent::FrameReceived(err_payload.to_owned()),
            Duration::from_secs(2),
        );
        assert_eq!(*engine.state(), WsState::Connected);
        assert!(engine.pruned_products().contains(&p_bad));
        assert!(!step4
            .commands
            .iter()
            .any(|c| matches!(c, WsCommand::CloseConnection)));
        assert_eq!(step4.commands.len(), 1);
        match &step4.commands[0] {
            WsCommand::SendText(json) => {
                assert!(json.contains("SYNA"));
                assert!(!json.contains("SYNBAD"));
            }
            other => panic!("expected SendText resend, got {other:?}"),
        }
        assert!(matches!(
            &step4.notifications[0],
            WsNotification::ProductPruned { product, .. } if product == &p_bad
        ));

        // On reconnect, SYNBAD stays omitted from re-subscribed batches.
        let step5 = engine.handle_event(
            WsEvent::Disconnected {
                reason: WsTransportError::Receive,
            },
            Duration::from_secs(3),
        );
        assert!(matches!(
            step5.commands.as_slice(),
            [WsCommand::ScheduleReconnect { attempt: 0, .. }]
        ));
        engine.handle_event(WsEvent::BackoffElapsed, Duration::from_secs(4));
        engine.handle_event(WsEvent::AuthSucceeded(tok("tok-2")), Duration::from_secs(4));
        let step6 = engine.handle_event(WsEvent::Connected, Duration::from_secs(4));
        assert_eq!(step6.commands.len(), 2);
        for cmd in &step6.commands {
            if let WsCommand::SendText(json) = cmd {
                assert!(!json.contains("SYNBAD"));
            }
        }
    }

    #[test]
    fn fails_fast_on_auth_unauthorized_and_refreshes_once_on_ws_401() {
        let mut engine = WsEngine::new(WsConfig::default()).unwrap();
        engine.handle_event(WsEvent::Start, Duration::ZERO);
        let step =
            engine.handle_event(WsEvent::AuthFailed(AuthError::Unauthorized), Duration::ZERO);
        assert_eq!(
            *engine.state(),
            WsState::Failed(WsFailureReason::AuthUnauthorized)
        );
        assert!(step.commands.is_empty());
        assert!(matches!(
            step.notifications.as_slice(),
            [WsNotification::FatalError(WsError::Auth(
                AuthError::Unauthorized
            ))]
        ));
        // Terminal state ignores further events.
        let after = engine.handle_event(WsEvent::Start, Duration::from_secs(10));
        assert!(after.commands.is_empty());
        assert!(after.notifications.is_empty());

        // WS handshake 401 invalidates once, then falls back to backoff if 401 repeats.
        let cfg = WsConfig {
            backoff: BackoffPolicy {
                max_reconnect_attempts: Some(1),
                ..BackoffPolicy::default()
            },
            ..WsConfig::default()
        };
        let mut ws_engine = WsEngine::new(cfg).unwrap();
        ws_engine.handle_event(WsEvent::Start, Duration::ZERO);
        ws_engine.handle_event(WsEvent::AuthSucceeded(tok("stale-tok")), Duration::ZERO);

        let retry = ws_engine.handle_event(
            WsEvent::ConnectFailed(WsTransportError::Unauthorized),
            Duration::ZERO,
        );
        assert_eq!(*ws_engine.state(), WsState::Authenticating);
        assert!(matches!(
            retry.commands.as_slice(),
            [WsCommand::InvalidateAndRefreshAuth { rejected }]
                if rejected.expose_secret() == "stale-tok"
        ));

        ws_engine.handle_event(WsEvent::AuthSucceeded(tok("fresh-tok")), Duration::ZERO);
        let second_401 = ws_engine.handle_event(
            WsEvent::ConnectFailed(WsTransportError::Unauthorized),
            Duration::ZERO,
        );
        assert!(matches!(
            second_401.commands.as_slice(),
            [WsCommand::ScheduleReconnect { attempt: 0, .. }]
        ));
    }

    #[test]
    fn ignores_unrequested_missing_product_errors() {
        let mut engine = WsEngine::new(WsConfig::default()).unwrap();
        engine.handle_event(
            WsEvent::Subscribe(vec![ProductId::rofx("SYNA").unwrap()]),
            Duration::ZERO,
        );
        engine.handle_event(WsEvent::Start, Duration::ZERO);
        engine.handle_event(WsEvent::AuthSucceeded(tok("tok-1")), Duration::ZERO);
        engine.handle_event(WsEvent::Connected, Duration::ZERO);

        let sent = engine.handle_event(
            WsEvent::FrameReceived(
                r#"{"status":"ERROR","description":"Product UNREQUESTED:ROFX don't exist"}"#
                    .to_owned(),
            ),
            Duration::from_secs(2),
        );
        assert!(engine.pruned_products().is_empty());
        assert_eq!(engine.stats().products_pruned, 0);
        assert!(matches!(
            sent.notifications.as_slice(),
            [WsNotification::ServerError(ProtocolErrorFrame {
                missing_product: Some(_),
                ..
            })]
        ));
    }

    #[test]
    fn tick_sends_heartbeat_ping_and_enforces_idle_timeout() {
        let cfg = WsConfig {
            heartbeat_interval: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(25),
            ..WsConfig::default()
        };
        let mut engine = WsEngine::new(cfg).unwrap();
        engine.handle_event(WsEvent::Start, Duration::ZERO);
        engine.handle_event(WsEvent::AuthSucceeded(tok("tok-hb")), Duration::ZERO);
        engine.handle_event(WsEvent::Connected, Duration::ZERO);

        assert_eq!(
            engine.next_timer_delay(Duration::ZERO),
            Some(Duration::from_secs(10))
        );

        let ping1 = engine.handle_event(WsEvent::Tick, Duration::from_secs(10));
        assert!(matches!(ping1.commands.as_slice(), [WsCommand::SendPing]));
        assert_eq!(*engine.state(), WsState::Connected);

        let ping2 = engine.handle_event(WsEvent::Tick, Duration::from_secs(20));
        assert!(matches!(ping2.commands.as_slice(), [WsCommand::SendPing]));

        let idle = engine.handle_event(WsEvent::Tick, Duration::from_secs(25));
        assert!(matches!(
            idle.commands.as_slice(),
            [
                WsCommand::CloseConnection,
                WsCommand::ScheduleReconnect { attempt: 0, .. }
            ]
        ));
        assert_eq!(
            idle.notifications,
            vec![WsNotification::Disconnected {
                reason: WsTransportError::IdleTimeout
            }]
        );
    }

    #[test]
    fn custom_subscription_entries_apply_to_standard_while_indices_keep_index_entries() {
        let cfg = WsConfig {
            subscription_entries: Some(vec![MdEntry::Bi, MdEntry::Of, MdEntry::La]),
            ..WsConfig::default()
        };
        let mut engine = WsEngine::new(cfg).unwrap();
        engine.handle_event(
            WsEvent::Subscribe(vec![
                ProductId::rofx("MERV - XMEV - CABLE - 1D").unwrap(),
                ProductId::rofx("MERV - XMEV - SYNB30 - 72hs").unwrap(),
                ProductId::rofx("DLR/SPOT").unwrap(),
            ]),
            Duration::ZERO,
        );
        engine.handle_event(WsEvent::Start, Duration::ZERO);
        engine.handle_event(WsEvent::AuthSucceeded(tok("tok-custom")), Duration::ZERO);
        let connected = engine.handle_event(WsEvent::Connected, Duration::ZERO);

        let sent_frames: Vec<&str> = connected
            .commands
            .iter()
            .filter_map(|cmd| match cmd {
                WsCommand::SendText(text) => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(sent_frames.len(), 2);
        assert!(sent_frames[0].contains(r#""entries":["BI","OF","LA"]"#));
        assert!(sent_frames[0].contains("MERV - XMEV - CABLE - 1D"));
        assert!(sent_frames[0].contains("MERV - XMEV - SYNB30 - 72hs"));
        assert!(sent_frames[1].contains(r#""entries":["IV","LA","OP","CL","HI","LO"]"#));
        assert!(sent_frames[1].contains("DLR/SPOT"));
    }

    #[test]
    fn flapping_sessions_receiving_md_do_not_reset_reconnect_budget_before_healthy_threshold() {
        let cfg = WsConfig {
            healthy_session_threshold: Duration::from_secs(30),
            backoff: BackoffPolicy {
                initial_delay: Duration::from_millis(500),
                max_delay: Duration::from_secs(10),
                jitter_ratio_pct: 0,
                max_reconnect_attempts: Some(2),
            },
            ..WsConfig::default()
        };
        let mut engine = WsEngine::new(cfg).unwrap();
        let md_frame = r#"{"type":"Md","timestamp":1700000000,"instrumentId":{"symbol":"SYNA","marketId":"ROFX"},"marketData":{"LA":{"price":100.0}}}"#;

        // Session 0: short session (5s < 30s) receives Md, then drops -> attempt 0 scheduled.
        engine.handle_event(WsEvent::Start, Duration::ZERO);
        engine.handle_event(WsEvent::AuthSucceeded(tok("t1")), Duration::ZERO);
        engine.handle_event(WsEvent::Connected, Duration::ZERO);
        let md0 = engine.handle_event(
            WsEvent::FrameReceived(md_frame.to_owned()),
            Duration::from_secs(1),
        );
        assert!(matches!(
            md0.notifications.as_slice(),
            [WsNotification::MarketData(_)]
        ));
        let d0 = engine.handle_event(
            WsEvent::Disconnected {
                reason: WsTransportError::Receive,
            },
            Duration::from_secs(5),
        );
        assert!(matches!(
            d0.commands.as_slice(),
            [WsCommand::ScheduleReconnect { attempt: 0, delay }]
                if *delay == Duration::from_millis(500)
        ));

        // Session 1: another short session receives Md, then drops -> attempt 1 scheduled (1000ms).
        engine.handle_event(WsEvent::BackoffElapsed, Duration::from_secs(6));
        engine.handle_event(WsEvent::AuthSucceeded(tok("t2")), Duration::from_secs(6));
        engine.handle_event(WsEvent::Connected, Duration::from_secs(6));
        engine.handle_event(
            WsEvent::FrameReceived(md_frame.to_owned()),
            Duration::from_secs(7),
        );
        let d1 = engine.handle_event(
            WsEvent::Disconnected {
                reason: WsTransportError::Receive,
            },
            Duration::from_secs(10),
        );
        assert!(matches!(
            d1.commands.as_slice(),
            [WsCommand::ScheduleReconnect { attempt: 1, delay }]
                if *delay == Duration::from_secs(1)
        ));

        // Session 2: short session receives Md -> exhausts max_reconnect_attempts = 2.
        engine.handle_event(WsEvent::BackoffElapsed, Duration::from_secs(11));
        engine.handle_event(WsEvent::AuthSucceeded(tok("t3")), Duration::from_secs(11));
        engine.handle_event(WsEvent::Connected, Duration::from_secs(11));
        engine.handle_event(
            WsEvent::FrameReceived(md_frame.to_owned()),
            Duration::from_secs(12),
        );
        let d2 = engine.handle_event(
            WsEvent::Disconnected {
                reason: WsTransportError::Receive,
            },
            Duration::from_secs(15),
        );
        assert_eq!(
            *engine.state(),
            WsState::Failed(WsFailureReason::ReconnectExhausted { attempts: 2 })
        );
        assert!(matches!(
            d2.notifications.as_slice(),
            [
                WsNotification::Disconnected { .. },
                WsNotification::FatalError(WsError::ReconnectExhausted { attempts: 2 })
            ]
        ));

        // Healthy session (>= 30s) DOES reset reconnect_attempt to 0 on disconnect.
        let cfg_healthy = WsConfig {
            healthy_session_threshold: Duration::from_secs(30),
            backoff: BackoffPolicy {
                initial_delay: Duration::from_millis(500),
                max_delay: Duration::from_secs(10),
                jitter_ratio_pct: 0,
                max_reconnect_attempts: Some(2),
            },
            ..WsConfig::default()
        };
        let mut healthy_engine = WsEngine::new(cfg_healthy).unwrap();
        healthy_engine.handle_event(WsEvent::Start, Duration::ZERO);
        healthy_engine.handle_event(WsEvent::AuthSucceeded(tok("t1")), Duration::ZERO);
        healthy_engine.handle_event(WsEvent::Connected, Duration::ZERO);
        let short_drop = healthy_engine.handle_event(
            WsEvent::Disconnected {
                reason: WsTransportError::Receive,
            },
            Duration::from_secs(5),
        );
        assert!(matches!(
            short_drop.commands.as_slice(),
            [WsCommand::ScheduleReconnect { attempt: 0, .. }]
        ));
        healthy_engine.handle_event(WsEvent::BackoffElapsed, Duration::from_secs(6));
        healthy_engine.handle_event(WsEvent::AuthSucceeded(tok("t2")), Duration::from_secs(6));
        healthy_engine.handle_event(WsEvent::Connected, Duration::from_secs(6));
        let healthy_drop = healthy_engine.handle_event(
            WsEvent::Disconnected {
                reason: WsTransportError::Receive,
            },
            Duration::from_secs(40),
        );
        assert!(matches!(
            healthy_drop.commands.as_slice(),
            [WsCommand::ScheduleReconnect { attempt: 0, .. }]
        ));
    }
}
