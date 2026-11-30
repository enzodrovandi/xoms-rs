//! Async [`MarketDataClient`] exposing primary REST catalogs and conflated WebSocket streams.

use std::sync::Arc;

use pyo3::prelude::*;

use xoms_core::clock::{Clock, Sleeper, SystemClock, TokioSleeper};
use xoms_core::rest::{AuthManager, HttpTransport, ReqwestTransport, RestClient};
use xoms_core::types::ProductId as CoreProductId;

use crate::convert::parse_symbol_products;
use crate::errors::rest_err;
use crate::journal::DeliveryMode;
use crate::runtime::spawn_lazy_coro;
use crate::stream::{MarketDataStream, StreamFactory};
use crate::types::{InstrumentCatalog, ProductId, RetryPolicy, WsConfig, XomsConfig};

enum CatalogEndpoint {
    AllWithFallback,
    All,
    Details,
}

/// High-level async Primary / xOMS Market Data client for REST catalogs and WebSocket streams.
#[pyclass(module = "pyxoms")]
pub struct MarketDataClient {
    config: XomsConfig,
    ws_config: WsConfig,
    retry_policy: RetryPolicy,
    auth: Arc<AuthManager>,
    rest: RestClient,
}

impl MarketDataClient {
    pub(crate) fn from_http_transport(
        config: XomsConfig,
        ws_config: WsConfig,
        retry_policy: RetryPolicy,
        http_transport: Arc<dyn HttpTransport>,
    ) -> Self {
        let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
        let sleeper: Arc<dyn Sleeper> = Arc::new(TokioSleeper);
        let rest = RestClient::with_components(
            config.as_core().clone(),
            http_transport,
            clock,
            sleeper,
            retry_policy.as_core(),
        );
        let auth = Arc::clone(rest.auth());
        Self {
            config,
            ws_config,
            retry_policy,
            auth,
            rest,
        }
    }

    fn fetch_catalog_op(&self, py: Python<'_>, endpoint: CatalogEndpoint) -> PyResult<Py<PyAny>> {
        let rest = self.rest.clone();
        spawn_lazy_coro(
            py,
            async move {
                let catalog = match endpoint {
                    CatalogEndpoint::AllWithFallback => rest.fetch_catalog().await,
                    CatalogEndpoint::All => rest.fetch_instruments_all().await,
                    CatalogEndpoint::Details => rest.fetch_instruments_details().await,
                }
                .map_err(rest_err)?;
                Ok(catalog)
            },
            |py, catalog| Ok(Py::new(py, InstrumentCatalog::from(catalog))?.into_any()),
        )
    }
}

#[pymethods]
impl MarketDataClient {
    #[new]
    #[pyo3(signature = (config, ws_config=None, retry_policy=None))]
    fn new(
        config: &XomsConfig,
        ws_config: Option<&WsConfig>,
        retry_policy: Option<&RetryPolicy>,
    ) -> PyResult<Self> {
        let transport: Arc<dyn HttpTransport> = Arc::new(
            ReqwestTransport::new()
                .map_err(|_| rest_err(xoms_core::error::RestError::ClientBuild))?,
        );
        let resolved_ws = ws_config
            .cloned()
            .unwrap_or_else(|| WsConfig::from(xoms_core::ws::WsConfig::default()));
        let resolved_retry = retry_policy
            .cloned()
            .unwrap_or_else(|| RetryPolicy::from(xoms_core::rest::RetryPolicy::default()));

        Ok(Self::from_http_transport(
            config.clone(),
            resolved_ws,
            resolved_retry,
            transport,
        ))
    }

    fn fetch_catalog(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.fetch_catalog_op(py, CatalogEndpoint::AllWithFallback)
    }

    fn fetch_instruments_all(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.fetch_catalog_op(py, CatalogEndpoint::All)
    }

    fn fetch_instruments_details(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.fetch_catalog_op(py, CatalogEndpoint::Details)
    }

    #[pyo3(signature = (symbols=None, *, products=None, ws_config=None, delivery=None))]
    fn stream(
        &self,
        py: Python<'_>,
        symbols: Option<Vec<String>>,
        products: Option<Vec<Py<ProductId>>>,
        ws_config: Option<&WsConfig>,
        delivery: Option<&DeliveryMode>,
    ) -> PyResult<MarketDataStream> {
        let mut initial_products: Vec<CoreProductId> = match symbols {
            Some(syms) => parse_symbol_products(&syms)?,
            None => Vec::new(),
        };
        if let Some(prods) = products {
            for prod in prods {
                initial_products.push(prod.borrow(py).as_core().clone());
            }
        }

        let core_ws_config = ws_config
            .cloned()
            .unwrap_or_else(|| self.ws_config.clone())
            .to_core();

        let factory = StreamFactory::Production {
            config: self.config.as_core().clone(),
            ws_config: core_ws_config,
            auth: Arc::clone(&self.auth),
        };

        Ok(MarketDataStream::from_factory(
            factory,
            initial_products,
            delivery.map(|mode| mode.to_core()).unwrap_or_default(),
        ))
    }

    #[getter]
    fn config(&self) -> XomsConfig {
        self.config.clone()
    }

    #[getter]
    fn ws_config(&self) -> WsConfig {
        self.ws_config.clone()
    }

    #[getter]
    fn retry_policy(&self) -> RetryPolicy {
        self.retry_policy.clone()
    }

    fn __repr__(&self) -> String {
        format!(
            "MarketDataClient(env={:?}, api_url={:?})",
            self.config.as_core().env().to_string(),
            self.config.as_core().api_url().as_str()
        )
    }
}
