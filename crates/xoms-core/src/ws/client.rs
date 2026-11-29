//! Async WebSocket driver combining [`WsEngine`], [`AuthManager`], [`WsTransport`], [`Clock`], and [`Sleeper`].

use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc::{self, error::TryRecvError};

use crate::clock::{Clock, Sleeper, SystemClock, TokioSleeper};
use crate::config::XomsConfig;
use crate::conflation::{ConflatedQuote, Conflator};
use crate::error::{AuthError, WsError};
use crate::rest::AuthManager;
use crate::types::{ParsedSymbol, ProductId};
use crate::ws::config::{process_entropy_jitter_seed, WsConfig, DEFAULT_JITTER_SEED};
use crate::ws::state::{
    WsCommand, WsEngine, WsEvent, WsFailureReason, WsNotification, WsState, WsStats,
};
use crate::ws::transport::{
    TungsteniteTransport, WsConnection, WsMessage, WsTransport, WsTransportError,
};

/// External control signal delivered to [`WsClient::next_event_with_control`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsControl {
    /// Register or add products to the active subscription set.
    Subscribe(Vec<ProductId>),
    /// Gracefully shut down the WebSocket engine and close any open connection.
    Shutdown,
}

enum ConnectedAction {
    Message(Result<Option<WsMessage>, WsTransportError>),
    TimerTick,
}

/// High-level async WebSocket Market Data client built on the Sans-I/O [`WsEngine`].
pub struct WsClient {
    config: XomsConfig,
    auth: Arc<AuthManager>,
    transport: Arc<dyn WsTransport>,
    clock: Arc<dyn Clock>,
    sleeper: Arc<dyn Sleeper>,
    engine: WsEngine,
    connection: Option<Box<dyn WsConnection>>,
    pending_notifications: VecDeque<WsNotification>,
    pending_reconnect: Option<Duration>,
}

impl WsClient {
    /// Creates a production [`WsClient`] backed by [`TungsteniteTransport`] (`rustls`),
    /// [`SystemClock`], and [`TokioSleeper`].
    ///
    /// # Errors
    ///
    /// Returns [`WsError::Config`] if `ws_config` fails validation.
    pub fn new(
        config: XomsConfig,
        mut ws_config: WsConfig,
        auth: Arc<AuthManager>,
    ) -> Result<Self, WsError> {
        let transport: Arc<dyn WsTransport> = Arc::new(TungsteniteTransport::new());
        let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
        let sleeper: Arc<dyn Sleeper> = Arc::new(TokioSleeper);
        if ws_config.jitter_seed == DEFAULT_JITTER_SEED {
            ws_config.jitter_seed = process_entropy_jitter_seed(clock.now_utc().as_nanosecond());
        }
        Self::with_components(config, ws_config, auth, transport, clock, sleeper)
    }

    /// Creates a [`WsClient`] with injected transport, clock, and sleeper components.
    ///
    /// # Errors
    ///
    /// Returns [`WsError::Config`] if `ws_config` fails validation.
    pub fn with_components(
        config: XomsConfig,
        ws_config: WsConfig,
        auth: Arc<AuthManager>,
        transport: Arc<dyn WsTransport>,
        clock: Arc<dyn Clock>,
        sleeper: Arc<dyn Sleeper>,
    ) -> Result<Self, WsError> {
        let engine = WsEngine::new(ws_config)?;
        Ok(Self {
            config,
            auth,
            transport,
            clock,
            sleeper,
            engine,
            connection: None,
            pending_notifications: VecDeque::new(),
            pending_reconnect: None,
        })
    }

    /// Registers or adds [`ProductId`] subscriptions (dispatched immediately if connected).
    ///
    /// # Errors
    ///
    /// Returns [`WsError`] if the engine is already closed or failed, or if sending fails fatally.
    pub async fn subscribe_products(&mut self, products: Vec<ProductId>) -> Result<(), WsError> {
        self.ensure_not_terminal()?;
        let now = self.clock.now_monotonic();
        let step = self.engine.handle_event(WsEvent::Subscribe(products), now);
        self.process_step_output(step).await
    }

    /// Parses and subscribes symbol strings using [`ParsedSymbol::parse`].
    ///
    /// # Errors
    ///
    /// Returns [`WsError::Protocol`] on an invalid symbol string or [`WsError`] on terminal engine state.
    pub async fn subscribe_symbols<I, S>(&mut self, symbols: I) -> Result<(), WsError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut products = Vec::new();
        for symbol in symbols {
            products.push(ParsedSymbol::parse(symbol.as_ref())?.to_product_id());
        }
        self.subscribe_products(products).await
    }

    /// Initiates authentication and WebSocket handshake (driving backoff retries until connected or failed).
    ///
    /// # Errors
    ///
    /// Returns [`WsError`] on fail-fast 401 auth failure, exhausted reconnect attempts, or closed state.
    pub async fn connect(&mut self) -> Result<(), WsError> {
        match self.engine.state() {
            WsState::Connected => return Ok(()),
            WsState::Closed => return Err(WsError::Closed),
            WsState::Failed(WsFailureReason::AuthUnauthorized) => {
                return Err(WsError::Auth(AuthError::Unauthorized));
            }
            WsState::Failed(WsFailureReason::ReconnectExhausted { attempts }) => {
                return Err(WsError::ReconnectExhausted {
                    attempts: *attempts,
                });
            }
            WsState::Disconnected => {
                let step = self
                    .engine
                    .handle_event(WsEvent::Start, self.clock.now_monotonic());
                self.process_step_output(step).await?;
            }
            WsState::Authenticating | WsState::Connecting | WsState::BackoffWaiting { .. } => {}
        }

        loop {
            match self.engine.state() {
                WsState::Connected => return Ok(()),
                WsState::Closed => return Err(WsError::Closed),
                WsState::Failed(WsFailureReason::AuthUnauthorized) => {
                    return Err(WsError::Auth(AuthError::Unauthorized));
                }
                WsState::Failed(WsFailureReason::ReconnectExhausted { attempts }) => {
                    return Err(WsError::ReconnectExhausted {
                        attempts: *attempts,
                    });
                }
                WsState::BackoffWaiting { delay, .. } => {
                    let wait = self.pending_reconnect.take().unwrap_or(*delay);
                    self.sleeper.sleep(wait).await;
                    let step = self
                        .engine
                        .handle_event(WsEvent::BackoffElapsed, self.clock.now_monotonic());
                    self.process_step_output(step).await?;
                }
                WsState::Disconnected => {
                    let step = self
                        .engine
                        .handle_event(WsEvent::Start, self.clock.now_monotonic());
                    self.process_step_output(step).await?;
                }
                WsState::Authenticating | WsState::Connecting => {
                    return Err(WsError::Config(
                        "unexpected intermediate WebSocket state during connect".to_owned(),
                    ));
                }
            }
        }
    }

    /// Drives the connection forward and returns the next [`WsNotification`], or `Ok(None)` when closed.
    ///
    /// Automatically handles control `Ping`/`Pong` frames, anti-batch-poisoning resends,
    /// heartbeat ticks, idle timeouts, and reconnect backoff + token refresh.
    ///
    /// # Errors
    ///
    /// Returns [`WsError`] if the engine enters a terminal failure state.
    pub async fn next_event(&mut self) -> Result<Option<WsNotification>, WsError> {
        loop {
            if let Some(notif) = self.pop_pending_notification() {
                return notif;
            }

            match self.engine.state().clone() {
                WsState::Closed => return Ok(None),
                WsState::Failed(WsFailureReason::AuthUnauthorized) => {
                    return Err(WsError::Auth(AuthError::Unauthorized));
                }
                WsState::Failed(WsFailureReason::ReconnectExhausted { attempts }) => {
                    return Err(WsError::ReconnectExhausted { attempts });
                }
                WsState::Disconnected => {
                    let step = self
                        .engine
                        .handle_event(WsEvent::Start, self.clock.now_monotonic());
                    self.process_step_output(step).await?;
                }
                WsState::BackoffWaiting { delay, .. } => {
                    let wait = self.pending_reconnect.take().unwrap_or(delay);
                    self.sleeper.sleep(wait).await;
                    let step = self
                        .engine
                        .handle_event(WsEvent::BackoffElapsed, self.clock.now_monotonic());
                    self.process_step_output(step).await?;
                }
                WsState::Authenticating | WsState::Connecting => {
                    return Err(WsError::Config(
                        "unexpected intermediate WebSocket state during next_event".to_owned(),
                    ));
                }
                WsState::Connected => {
                    self.step_connected().await?;
                }
            }
        }
    }

    /// Cancel-safe variant of [`Self::next_event`] that races external [`WsControl`] commands
    /// against socket I/O and timers without aborting in-flight authentication or handshakes.
    ///
    /// # Errors
    ///
    /// Returns [`WsError`] if the engine enters a terminal failure state or an active
    /// subscription dispatch fails fatally.
    pub async fn next_event_with_control(
        &mut self,
        control_rx: &mut mpsc::Receiver<WsControl>,
    ) -> Result<Option<WsNotification>, WsError> {
        let mut control_closed = false;
        loop {
            if let Some(notif) = self.pop_pending_notification() {
                return notif;
            }

            self.drain_control_queue(control_rx, &mut control_closed)
                .await?;

            if let Some(notif) = self.pop_pending_notification() {
                return notif;
            }

            match self.engine.state().clone() {
                WsState::Closed => return Ok(None),
                WsState::Failed(WsFailureReason::AuthUnauthorized) => {
                    return Err(WsError::Auth(AuthError::Unauthorized));
                }
                WsState::Failed(WsFailureReason::ReconnectExhausted { attempts }) => {
                    return Err(WsError::ReconnectExhausted { attempts });
                }
                WsState::Disconnected => {
                    let step = self
                        .engine
                        .handle_event(WsEvent::Start, self.clock.now_monotonic());
                    self.process_step_output(step).await?;
                }
                WsState::BackoffWaiting { delay, .. } => {
                    let wait = self.pending_reconnect.take().unwrap_or(delay);
                    let wait_start = self.clock.now_monotonic();

                    enum BackoffAction {
                        Control(Option<WsControl>),
                        Elapsed,
                    }

                    let action = tokio::select! {
                        biased;
                        cmd = control_rx.recv(), if !control_closed => BackoffAction::Control(cmd),
                        () = self.sleeper.sleep(wait) => BackoffAction::Elapsed,
                    };

                    match action {
                        BackoffAction::Control(Some(WsControl::Shutdown)) => {
                            self.shutdown().await;
                        }
                        BackoffAction::Control(Some(WsControl::Subscribe(products))) => {
                            let elapsed = self.clock.now_monotonic().saturating_sub(wait_start);
                            self.pending_reconnect = Some(wait.saturating_sub(elapsed));
                            self.subscribe_products(products).await?;
                        }
                        BackoffAction::Control(None) => {
                            let elapsed = self.clock.now_monotonic().saturating_sub(wait_start);
                            self.pending_reconnect = Some(wait.saturating_sub(elapsed));
                            control_closed = true;
                        }
                        BackoffAction::Elapsed => {
                            let step = self
                                .engine
                                .handle_event(WsEvent::BackoffElapsed, self.clock.now_monotonic());
                            self.process_step_output(step).await?;
                        }
                    }
                }
                WsState::Authenticating | WsState::Connecting => {
                    return Err(WsError::Config(
                        "unexpected intermediate WebSocket state during next_event_with_control"
                            .to_owned(),
                    ));
                }
                WsState::Connected => {
                    self.step_connected_with_control(control_rx, &mut control_closed)
                        .await?;
                }
            }
        }
    }

    fn pop_pending_notification(&mut self) -> Option<Result<Option<WsNotification>, WsError>> {
        self.pending_notifications
            .pop_front()
            .map(|notif| match notif {
                WsNotification::FatalError(err) => Err(err),
                other => Ok(Some(other)),
            })
    }

    async fn drain_control_queue(
        &mut self,
        control_rx: &mut mpsc::Receiver<WsControl>,
        control_closed: &mut bool,
    ) -> Result<(), WsError> {
        if *control_closed {
            return Ok(());
        }
        loop {
            match control_rx.try_recv() {
                Ok(WsControl::Shutdown) => {
                    self.shutdown().await;
                    break;
                }
                Ok(WsControl::Subscribe(products)) => {
                    self.subscribe_products(products).await?;
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    *control_closed = true;
                    break;
                }
            }
        }
        Ok(())
    }

    /// Gracefully shuts down the engine and closes any active WebSocket connection.
    pub async fn shutdown(&mut self) {
        let step = self
            .engine
            .handle_event(WsEvent::Shutdown, self.clock.now_monotonic());
        for notif in step.notifications {
            self.pending_notifications.push_back(notif);
        }
        if let Some(mut conn) = self.connection.take() {
            let _ = conn.close().await;
        }
        self.pending_reconnect = None;
    }

    /// Returns a reference to the stateful [`Conflator`].
    #[must_use]
    pub fn conflator(&self) -> &Conflator {
        self.engine.conflator()
    }

    /// Drains all updated [`ConflatedQuote`] snapshots since the last drain.
    pub fn drain_dirty(&mut self) -> Vec<ConflatedQuote> {
        self.engine.conflator_mut().drain_dirty()
    }

    /// Returns the current lifecycle [`WsState`].
    #[must_use]
    pub fn state(&self) -> &WsState {
        self.engine.state()
    }

    /// Returns cumulative WebSocket session statistics.
    #[must_use]
    pub fn stats(&self) -> &WsStats {
        self.engine.stats()
    }

    /// Returns products pruned by missing-product server errors.
    #[must_use]
    pub fn pruned_products(&self) -> &BTreeSet<ProductId> {
        self.engine.pruned_products()
    }

    fn ensure_not_terminal(&self) -> Result<(), WsError> {
        match self.engine.state() {
            WsState::Closed => Err(WsError::Closed),
            WsState::Failed(WsFailureReason::AuthUnauthorized) => {
                Err(WsError::Auth(AuthError::Unauthorized))
            }
            WsState::Failed(WsFailureReason::ReconnectExhausted { attempts }) => {
                Err(WsError::ReconnectExhausted {
                    attempts: *attempts,
                })
            }
            _ => Ok(()),
        }
    }

    async fn step_connected(&mut self) -> Result<(), WsError> {
        let next_tick_in = self
            .engine
            .next_timer_delay(self.clock.now_monotonic())
            .unwrap_or(self.engine.config().heartbeat_interval);

        let Some(conn) = self.connection.as_mut() else {
            return self.handle_missing_connection().await;
        };

        let action = tokio::select! {
            biased;
            res = conn.next_message() => ConnectedAction::Message(res),
            () = self.sleeper.sleep(next_tick_in) => ConnectedAction::TimerTick,
        };

        self.handle_connected_action(action).await
    }

    async fn step_connected_with_control(
        &mut self,
        control_rx: &mut mpsc::Receiver<WsControl>,
        control_closed: &mut bool,
    ) -> Result<(), WsError> {
        let next_tick_in = self
            .engine
            .next_timer_delay(self.clock.now_monotonic())
            .unwrap_or(self.engine.config().heartbeat_interval);

        let Some(conn) = self.connection.as_mut() else {
            return self.handle_missing_connection().await;
        };

        enum ConnectedControlAction {
            Control(Option<WsControl>),
            Inner(ConnectedAction),
        }

        let action = tokio::select! {
            biased;
            cmd = control_rx.recv(), if !*control_closed => ConnectedControlAction::Control(cmd),
            res = conn.next_message() => ConnectedControlAction::Inner(ConnectedAction::Message(res)),
            () = self.sleeper.sleep(next_tick_in) => ConnectedControlAction::Inner(ConnectedAction::TimerTick),
        };

        match action {
            ConnectedControlAction::Control(Some(WsControl::Shutdown)) => {
                self.shutdown().await;
                Ok(())
            }
            ConnectedControlAction::Control(Some(WsControl::Subscribe(products))) => {
                self.subscribe_products(products).await
            }
            ConnectedControlAction::Control(None) => {
                *control_closed = true;
                Ok(())
            }
            ConnectedControlAction::Inner(inner) => self.handle_connected_action(inner).await,
        }
    }

    async fn handle_missing_connection(&mut self) -> Result<(), WsError> {
        let step = self.engine.handle_event(
            WsEvent::Disconnected {
                reason: WsTransportError::Closed,
            },
            self.clock.now_monotonic(),
        );
        self.process_step_output(step).await
    }

    async fn handle_connected_action(&mut self, action: ConnectedAction) -> Result<(), WsError> {
        let now = self.clock.now_monotonic();
        match action {
            ConnectedAction::TimerTick => {
                let step = self.engine.handle_event(WsEvent::Tick, now);
                self.process_step_output(step).await
            }
            ConnectedAction::Message(Ok(Some(WsMessage::Text(text)))) => {
                let step = self.engine.handle_event(WsEvent::FrameReceived(text), now);
                self.process_step_output(step).await
            }
            ConnectedAction::Message(Ok(Some(WsMessage::Ping(payload)))) => {
                self.engine.record_transport_activity(now);
                let send_res = match self.connection.as_mut() {
                    Some(c) => c.send(WsMessage::Pong(payload)).await,
                    None => Err(WsTransportError::Closed),
                };
                if send_res.is_err() {
                    self.connection = None;
                    let step = self.engine.handle_event(
                        WsEvent::Disconnected {
                            reason: WsTransportError::Send,
                        },
                        self.clock.now_monotonic(),
                    );
                    return self.process_step_output(step).await;
                }
                Ok(())
            }
            ConnectedAction::Message(Ok(Some(WsMessage::Pong(_)))) => {
                self.engine.record_transport_activity(now);
                Ok(())
            }
            ConnectedAction::Message(Ok(Some(WsMessage::Close) | None)) => {
                self.connection = None;
                let step = self.engine.handle_event(
                    WsEvent::Disconnected {
                        reason: WsTransportError::Closed,
                    },
                    now,
                );
                self.process_step_output(step).await
            }
            ConnectedAction::Message(Err(reason)) => {
                self.connection = None;
                let step = self
                    .engine
                    .handle_event(WsEvent::Disconnected { reason }, now);
                self.process_step_output(step).await
            }
        }
    }

    async fn process_step_output(
        &mut self,
        initial: crate::ws::state::WsStepOutput,
    ) -> Result<(), WsError> {
        let mut queue = VecDeque::new();
        for notif in initial.notifications {
            self.pending_notifications.push_back(notif);
        }
        queue.extend(initial.commands);

        while let Some(cmd) = queue.pop_front() {
            let follow_up = match cmd {
                WsCommand::AcquireAuthToken => {
                    let event = match self.auth.get_token().await {
                        Ok(token) => WsEvent::AuthSucceeded(token),
                        Err(err) => WsEvent::AuthFailed(err),
                    };
                    Some(self.engine.handle_event(event, self.clock.now_monotonic()))
                }
                WsCommand::InvalidateAndRefreshAuth { rejected } => {
                    self.auth.invalidate_if_matches(&rejected).await;
                    let event = match self.auth.get_token().await {
                        Ok(token) => WsEvent::AuthSucceeded(token),
                        Err(err) => WsEvent::AuthFailed(err),
                    };
                    Some(self.engine.handle_event(event, self.clock.now_monotonic()))
                }
                WsCommand::Connect { token } => {
                    let ws_url = self.config.ws_url().clone();
                    let event = match self.transport.connect(ws_url, token).await {
                        Ok(conn) => {
                            self.connection = Some(conn);
                            WsEvent::Connected
                        }
                        Err(err) => {
                            self.connection = None;
                            WsEvent::ConnectFailed(err)
                        }
                    };
                    Some(self.engine.handle_event(event, self.clock.now_monotonic()))
                }
                WsCommand::SendText(payload) => {
                    let send_res = match self.connection.as_mut() {
                        Some(conn) => conn.send(WsMessage::Text(payload)).await,
                        None => Err(WsTransportError::Closed),
                    };
                    if let Err(err) = send_res {
                        self.connection = None;
                        queue.clear();
                        Some(self.engine.handle_event(
                            WsEvent::Disconnected { reason: err },
                            self.clock.now_monotonic(),
                        ))
                    } else {
                        None
                    }
                }
                WsCommand::SendPing => {
                    let send_res = match self.connection.as_mut() {
                        Some(conn) => conn.send(WsMessage::Ping(Vec::new())).await,
                        None => Err(WsTransportError::Closed),
                    };
                    if let Err(err) = send_res {
                        self.connection = None;
                        queue.clear();
                        Some(self.engine.handle_event(
                            WsEvent::Disconnected { reason: err },
                            self.clock.now_monotonic(),
                        ))
                    } else {
                        None
                    }
                }
                WsCommand::CloseConnection => {
                    if let Some(mut conn) = self.connection.take() {
                        let _ = conn.close().await;
                    }
                    None
                }
                WsCommand::ScheduleReconnect { delay, .. } => {
                    self.pending_reconnect = Some(delay);
                    None
                }
            };

            if let Some(next) = follow_up {
                for notif in next.notifications {
                    self.pending_notifications.push_back(notif);
                }
                queue.extend(next.commands);
            }
        }

        Ok(())
    }
}

impl fmt::Debug for WsClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WsClient")
            .field("config", &self.config)
            .field("engine", &self.engine)
            .field("has_connection", &self.connection.is_some())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;
    use rust_decimal::Decimal;

    use super::*;
    use crate::clock::{FakeClock, FakeSleeper};
    use crate::config::{Credentials, Environment};
    use crate::rest::transport::{
        HttpFuture, HttpRequest, HttpResponse, HttpTransport, HttpTransportError,
    };
    use crate::ws::config::BackoffPolicy;
    use crate::ws::transport::{FakeWsConnectionScript, FakeWsStep, FakeWsTransport};

    struct ScriptedAuthHttp {
        responses: std::sync::Mutex<VecDeque<Result<HttpResponse, HttpTransportError>>>,
    }

    impl ScriptedAuthHttp {
        fn new(responses: Vec<Result<HttpResponse, HttpTransportError>>) -> Self {
            Self {
                responses: std::sync::Mutex::new(responses.into_iter().collect()),
            }
        }
    }

    impl HttpTransport for ScriptedAuthHttp {
        fn send<'a>(&'a self, _request: HttpRequest) -> HttpFuture<'a> {
            let next = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("ScriptedAuthHttp ran out of responses");
            Box::pin(async move { next })
        }
    }

    fn synth_config() -> XomsConfig {
        let creds = Credentials::new("synth-ws-user", "synth-ws-pass!", None).unwrap();
        XomsConfig::new(
            Environment::Remarket,
            "https://api.remarkets.example.test",
            "wss://api.remarkets.example.test/",
            creds,
        )
        .unwrap()
    }

    fn fake_clock() -> Arc<FakeClock> {
        Arc::new(FakeClock::new(
            "2026-06-01T14:00:00Z".parse::<Timestamp>().unwrap(),
        ))
    }

    #[tokio::test]
    async fn streams_conflates_prunes_and_reconnects_with_token_refresh() {
        let clock = fake_clock();
        let sleeper = Arc::new(FakeSleeper::new(clock.clone()));
        let http = Arc::new(ScriptedAuthHttp::new(vec![
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-ws-1")],
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-ws-2")],
                Vec::new(),
            )),
        ]));
        let auth = Arc::new(AuthManager::new(synth_config(), http, clock.clone()));

        let conn_1 = FakeWsConnectionScript::new([
            FakeWsStep::Message(Ok(Some(WsMessage::Text(
                r#"{"status":"ERROR","description":"Product SYNBAD:ROFX don't exist"}"#.to_owned(),
            )))),
            FakeWsStep::Message(Ok(Some(WsMessage::Text(
                r#"{"type":"Md","timestamp":1700000000,"instrumentId":{"symbol":"SYNA","marketId":"ROFX"},"marketData":{"BI":[{"price":100.5,"size":10}]}}"#.to_owned(),
            )))),
            FakeWsStep::Message(Err(WsTransportError::Receive)),
        ]);
        let conn_2 = FakeWsConnectionScript::from_text_frames([
            r#"{"type":"Md","timestamp":1700000005,"instrumentId":{"symbol":"SYNA","marketId":"ROFX"},"marketData":{"LA":{"price":101.25,"size":3}}}"#,
        ]);

        let ws_transport = Arc::new(FakeWsTransport::with_outcomes([
            Err(WsTransportError::Unauthorized),
            Ok(conn_1),
            Ok(conn_2),
        ]));

        let ws_cfg = WsConfig {
            backoff: BackoffPolicy {
                initial_delay: Duration::from_secs(5),
                max_delay: Duration::from_secs(10),
                jitter_ratio_pct: 0,
                max_reconnect_attempts: Some(3),
            },
            ..WsConfig::default()
        };

        let mut client = WsClient::with_components(
            synth_config(),
            ws_cfg,
            auth,
            ws_transport.clone(),
            clock,
            sleeper.clone(),
        )
        .unwrap();

        client.subscribe_symbols(["SYNA", "SYNBAD"]).await.unwrap();
        client.connect().await.unwrap();

        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::Connected)
        ));
        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::ProductPruned { .. })
        ));
        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::MarketData(_))
        ));
        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::Disconnected {
                reason: WsTransportError::Receive
            })
        ));
        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::Connected)
        ));
        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::MarketData(_))
        ));

        // Conflated state retained BI from conn_1 while merging LA from conn_2.
        let quote = client.conflator().get_by_symbol("SYNA").unwrap();
        assert_eq!(quote.best_bid().unwrap().price, Decimal::new(1005, 1));
        assert_eq!(quote.last.as_ref().unwrap().price, Decimal::new(10125, 2));
        assert_eq!(client.drain_dirty().len(), 1);
        assert!(client
            .pruned_products()
            .contains(&ProductId::rofx("SYNBAD").unwrap()));

        // Verify WS 401 refresh used tok-ws-2, and conn_2 resubscribed only SYNA.
        let attempts = ws_transport.connect_attempts();
        assert_eq!(attempts.len(), 3);
        assert_eq!(attempts[0].token().expose_secret(), "tok-ws-1");
        assert_eq!(attempts[1].token().expose_secret(), "tok-ws-2");
        assert_eq!(sleeper.recorded_sleeps(), vec![Duration::from_secs(5)]);

        let conn2_sent = ws_transport.sent_messages(1).unwrap();
        assert_eq!(conn2_sent.len(), 1);
        match &conn2_sent[0] {
            WsMessage::Text(json) => {
                assert!(json.contains("SYNA"));
                assert!(!json.contains("SYNBAD"));
            }
            other => panic!("expected smd text, got {other:?}"),
        }

        client.shutdown().await;
        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::Closed)
        ));
        assert_eq!(client.next_event().await.unwrap(), None);

        let rendered = format!("{client:?}");
        assert!(!rendered.contains("tok-ws-1"));
        assert!(!rendered.contains("tok-ws-2"));
        assert!(!rendered.contains("synth-ws-pass!"));
    }

    #[tokio::test]
    async fn heartbeat_and_idle_timeout_trigger_via_pending_step_without_breaking_reads() {
        let clock = fake_clock();
        let sleeper = Arc::new(FakeSleeper::new(clock.clone()));
        let http = Arc::new(ScriptedAuthHttp::new(vec![Ok(HttpResponse::new(
            200,
            [("X-Auth-Token", "tok-hb-1")],
            Vec::new(),
        ))]));
        let auth = Arc::new(AuthManager::new(synth_config(), http, clock.clone()));

        let conn = FakeWsConnectionScript::new([
            FakeWsStep::PendingOnce,
            FakeWsStep::PendingOnce,
            FakeWsStep::PendingOnce,
        ]);
        let ws_transport = Arc::new(FakeWsTransport::with_outcomes([Ok(conn)]));
        let ws_cfg = WsConfig {
            heartbeat_interval: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(25),
            backoff: BackoffPolicy {
                max_reconnect_attempts: Some(0),
                ..BackoffPolicy::default()
            },
            ..WsConfig::default()
        };

        let mut client = WsClient::with_components(
            synth_config(),
            ws_cfg,
            auth,
            ws_transport.clone(),
            clock,
            sleeper.clone(),
        )
        .unwrap();
        client.connect().await.unwrap();
        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::Connected)
        ));

        // 10s -> SendPing, 20s -> SendPing, 25s -> idle timeout Disconnected + Err(ReconnectExhausted).
        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::Disconnected { .. })
        ));
        assert_eq!(
            client.next_event().await.unwrap_err(),
            WsError::ReconnectExhausted { attempts: 0 }
        );
        assert_eq!(
            sleeper.recorded_sleeps(),
            vec![
                Duration::from_secs(10),
                Duration::from_secs(10),
                Duration::from_secs(5),
            ]
        );
        let sent = ws_transport.sent_messages(0).unwrap();
        assert_eq!(
            sent,
            vec![WsMessage::Ping(Vec::new()), WsMessage::Ping(Vec::new())]
        );
        assert!(ws_transport.was_closed(0));
    }

    #[tokio::test]
    async fn send_failure_drops_remaining_stale_batches_and_recovers_on_reconnect() {
        let clock = fake_clock();
        let sleeper = Arc::new(FakeSleeper::new(clock.clone()));
        let http = Arc::new(ScriptedAuthHttp::new(vec![Ok(HttpResponse::new(
            200,
            [("X-Auth-Token", "tok-batch-err")],
            Vec::new(),
        ))]));
        let auth = Arc::new(AuthManager::new(synth_config(), http, clock.clone()));

        let failing_conn =
            FakeWsConnectionScript::default().with_send_error(WsTransportError::Send);
        let healthy_conn = FakeWsConnectionScript::from_text_frames([
            r#"{"type":"Md","timestamp":1700000000,"instrumentId":{"symbol":"SYNA","marketId":"ROFX"},"marketData":{"LA":{"price":111.0}}}"#,
        ]);
        let ws_transport = Arc::new(FakeWsTransport::with_outcomes([
            Ok(failing_conn),
            Ok(healthy_conn),
        ]));
        let ws_cfg = WsConfig {
            max_symbols_per_batch: 1,
            backoff: BackoffPolicy {
                initial_delay: Duration::from_secs(1),
                max_delay: Duration::from_secs(1),
                jitter_ratio_pct: 0,
                max_reconnect_attempts: Some(2),
            },
            ..WsConfig::default()
        };

        let mut client = WsClient::with_components(
            synth_config(),
            ws_cfg,
            auth,
            ws_transport.clone(),
            clock,
            sleeper,
        )
        .unwrap();
        client
            .subscribe_symbols(["SYNA", "SYNB", "SYNC"])
            .await
            .unwrap();
        client.connect().await.unwrap();

        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::Connected)
        ));
        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::Disconnected {
                reason: WsTransportError::Send
            })
        ));
        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::Connected)
        ));
        assert!(matches!(
            client.next_event().await.unwrap(),
            Some(WsNotification::MarketData(_))
        ));

        // First socket never queued stale remaining batches; second socket sent all 3 batches.
        assert!(ws_transport.sent_messages(0).unwrap().is_empty());
        assert_eq!(ws_transport.sent_messages(1).unwrap().len(), 3);
    }

    struct ChannelWsConn {
        inbound_rx: mpsc::UnboundedReceiver<Result<Option<WsMessage>, WsTransportError>>,
        sent: Arc<std::sync::Mutex<Vec<WsMessage>>>,
        closed: Arc<std::sync::atomic::AtomicBool>,
    }

    impl WsConnection for ChannelWsConn {
        fn send<'a>(&'a mut self, message: WsMessage) -> crate::ws::transport::WsFuture<'a, ()> {
            self.sent.lock().unwrap().push(message);
            Box::pin(async { Ok(()) })
        }

        fn next_message<'a>(&'a mut self) -> crate::ws::transport::WsFuture<'a, Option<WsMessage>> {
            Box::pin(async move {
                match self.inbound_rx.recv().await {
                    Some(res) => res,
                    None => Ok(None),
                }
            })
        }

        fn close<'a>(&'a mut self) -> crate::ws::transport::WsFuture<'a, ()> {
            self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    struct ChannelWsTransport {
        outcomes: std::sync::Mutex<VecDeque<Result<ChannelWsConn, WsTransportError>>>,
    }

    impl WsTransport for ChannelWsTransport {
        fn connect<'a>(
            &'a self,
            _url: url::Url,
            _token: crate::config::AuthToken,
        ) -> crate::ws::transport::WsFuture<'a, Box<dyn WsConnection>> {
            let next = self
                .outcomes
                .lock()
                .unwrap()
                .pop_front()
                .expect("ChannelWsTransport ran out of outcomes");
            Box::pin(async move { next.map(|c| Box::new(c) as Box<dyn WsConnection>) })
        }
    }

    struct NotifySleeper {
        gate: Arc<tokio::sync::Notify>,
        recorded: std::sync::Mutex<Vec<Duration>>,
    }

    impl NotifySleeper {
        fn new() -> Self {
            Self {
                gate: Arc::new(tokio::sync::Notify::new()),
                recorded: std::sync::Mutex::new(Vec::new()),
            }
        }
    }

    impl Sleeper for NotifySleeper {
        fn sleep<'a>(&'a self, duration: Duration) -> crate::clock::SleepFuture<'a> {
            self.recorded.lock().unwrap().push(duration);
            let gate = self.gate.clone();
            Box::pin(async move {
                gate.notified().await;
            })
        }
    }

    #[tokio::test]
    async fn control_subscribe_and_shutdown_wake_connected_session() {
        let clock = fake_clock();
        let sleeper = Arc::new(NotifySleeper::new());
        let http = Arc::new(ScriptedAuthHttp::new(vec![Ok(HttpResponse::new(
            200,
            [("X-Auth-Token", "tok-ctrl-1")],
            Vec::new(),
        ))]));
        let auth = Arc::new(AuthManager::new(synth_config(), http, clock.clone()));

        let (inbound_tx, inbound_rx) = mpsc::unbounded_channel();
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let conn = ChannelWsConn {
            inbound_rx,
            sent: sent.clone(),
            closed: closed.clone(),
        };
        let ws_transport = Arc::new(ChannelWsTransport {
            outcomes: std::sync::Mutex::new(VecDeque::from([Ok(conn)])),
        });

        let mut client = WsClient::with_components(
            synth_config(),
            WsConfig::default(),
            auth,
            ws_transport,
            clock,
            sleeper,
        )
        .unwrap();
        client.subscribe_symbols(["SYNA"]).await.unwrap();

        let (control_tx, mut control_rx) = mpsc::channel(8);

        assert!(matches!(
            client
                .next_event_with_control(&mut control_rx)
                .await
                .unwrap(),
            Some(WsNotification::Connected)
        ));
        assert_eq!(sent.lock().unwrap().len(), 1);

        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let driver = tokio::spawn(async move {
            let first = client.next_event_with_control(&mut control_rx).await;
            let _ = ready_tx.send(());
            let second = client.next_event_with_control(&mut control_rx).await;
            let third = client.next_event_with_control(&mut control_rx).await;
            (first, second, third)
        });

        // Wait a scheduler turn so driver parks inside step_connected_with_control.
        tokio::task::yield_now().await;

        control_tx
            .send(WsControl::Subscribe(vec![ProductId::rofx("SYNB").unwrap()]))
            .await
            .unwrap();
        inbound_tx
            .send(Ok(Some(WsMessage::Text(
                r#"{"type":"Md","timestamp":1700000000,"instrumentId":{"symbol":"SYNB","marketId":"ROFX"},"marketData":{"LA":{"price":120.0}}}"#.to_owned(),
            ))))
            .unwrap();
        ready_rx.await.unwrap();

        control_tx.send(WsControl::Shutdown).await.unwrap();
        let (first, second, third) = driver.await.unwrap();

        assert!(matches!(
            first.unwrap(),
            Some(WsNotification::MarketData(_))
        ));
        assert!(matches!(second.unwrap(), Some(WsNotification::Closed)));
        assert_eq!(third.unwrap(), None);
        assert!(closed.load(std::sync::atomic::Ordering::SeqCst));

        let sent_frames = sent.lock().unwrap();
        assert_eq!(sent_frames.len(), 2);
        match &sent_frames[1] {
            WsMessage::Text(json) => assert!(json.contains("SYNB")),
            other => panic!("expected smd text for SYNB, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn control_subscribe_during_backoff_registers_products_for_reconnect() {
        let clock = fake_clock();
        let sleeper = Arc::new(NotifySleeper::new());
        let http = Arc::new(ScriptedAuthHttp::new(vec![Ok(HttpResponse::new(
            200,
            [("X-Auth-Token", "tok-ctrl-backoff")],
            Vec::new(),
        ))]));
        let auth = Arc::new(AuthManager::new(synth_config(), http, clock.clone()));

        let (tx2, rx2) = mpsc::unbounded_channel();
        let sent_2 = Arc::new(std::sync::Mutex::new(Vec::new()));
        let closed_2 = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let ws_transport = Arc::new(ChannelWsTransport {
            outcomes: std::sync::Mutex::new(VecDeque::from([
                Err(WsTransportError::Connect),
                Ok(ChannelWsConn {
                    inbound_rx: rx2,
                    sent: sent_2.clone(),
                    closed: closed_2,
                }),
            ])),
        });

        let ws_cfg = WsConfig {
            backoff: BackoffPolicy {
                initial_delay: Duration::from_secs(10),
                max_delay: Duration::from_secs(10),
                jitter_ratio_pct: 0,
                max_reconnect_attempts: Some(2),
            },
            ..WsConfig::default()
        };

        let mut client = WsClient::with_components(
            synth_config(),
            ws_cfg,
            auth,
            ws_transport,
            clock,
            sleeper.clone(),
        )
        .unwrap();
        client.subscribe_symbols(["SYNA"]).await.unwrap();

        let (control_tx, mut control_rx) = mpsc::channel(8);
        let gate = sleeper.gate.clone();

        let driver = tokio::spawn(async move {
            let ev1 = client.next_event_with_control(&mut control_rx).await;
            let ev2 = client.next_event_with_control(&mut control_rx).await;
            (ev1, ev2, client)
        });

        tokio::task::yield_now().await;
        // Now parked inside BackoffWaiting. Send dynamic subscribe, then wake backoff timer.
        control_tx
            .send(WsControl::Subscribe(vec![ProductId::rofx("SYNB").unwrap()]))
            .await
            .unwrap();
        tokio::task::yield_now().await;
        assert!(matches!(sent_2.lock().unwrap().as_slice(), []));
        gate.notify_one();

        tx2.send(Ok(Some(WsMessage::Text(
            r#"{"type":"Md","timestamp":1700000001,"instrumentId":{"symbol":"SYNB","marketId":"ROFX"},"marketData":{"LA":{"price":99.0}}}"#.to_owned(),
        ))))
        .unwrap();

        let (ev1, ev2, mut client) = driver.await.unwrap();
        assert!(matches!(ev1.unwrap(), Some(WsNotification::Connected)));
        assert!(matches!(ev2.unwrap(), Some(WsNotification::MarketData(_))));

        client.shutdown().await;
        let sent_frames = sent_2.lock().unwrap();
        assert_eq!(sent_frames.len(), 1);
        match &sent_frames[0] {
            WsMessage::Text(json) => {
                assert!(json.contains("SYNA"));
                assert!(json.contains("SYNB"));
            }
            other => panic!("expected smd text, got {other:?}"),
        }
    }
}
