use tokio::runtime::Runtime;

use crate::client::{InferenceRequest, InferenceResponse, StreamChunk};
use crate::concurrency::ConcurrencySnapshot;
use crate::discovery::EndpointConfig;
use crate::engine::Engine;
use crate::error::{Error, NetworkKind};
use crate::health::HealthReport;
use crate::provider::ModelInfo;
use crate::secret::AsyncSecretStore;

/// Synchronous facade around `Engine` for threaded callers without an async runtime.
pub struct BlockingEngine {
    runtime: Runtime,
    inner: Engine,
}

impl BlockingEngine {
    pub fn new(engine: Engine) -> Result<Self, Error> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| Error::Network {
                endpoint: "runtime".into(),
                message: e.to_string(),
                kind: NetworkKind::Other,
            })?;
        Ok(Self {
            runtime,
            inner: engine,
        })
    }

    pub fn infer(&self, req: &InferenceRequest) -> Result<InferenceResponse, Error> {
        self.runtime.block_on(self.inner.infer(req))
    }

    pub fn infer_stream(
        &self,
        req: &InferenceRequest,
        on_chunk: &mut (dyn FnMut(StreamChunk) + Send),
    ) -> Result<InferenceResponse, Error> {
        self.runtime
            .block_on(self.inner.infer_stream(req, on_chunk))
    }

    pub fn discover_endpoint(&self, endpoint: &EndpointConfig) -> Result<Vec<ModelInfo>, Error> {
        self.runtime
            .block_on(self.inner.discover_endpoint(endpoint))
    }

    pub fn discover_endpoint_with_secrets(
        &self,
        endpoint: &EndpointConfig,
        secrets: &dyn AsyncSecretStore,
    ) -> Result<Vec<ModelInfo>, Error> {
        self.runtime
            .block_on(self.inner.discover_endpoint_with_secrets(endpoint, secrets))
    }

    pub fn probe_local_ports(
        &self,
        ports: &[u16],
        timeout: std::time::Duration,
    ) -> Vec<(EndpointConfig, Vec<ModelInfo>)> {
        self.runtime
            .block_on(self.inner.probe_local_ports(ports, timeout))
    }

    pub fn probe_local_ports_detailed(
        &self,
        ports: &[u16],
        timeout: std::time::Duration,
    ) -> Vec<(EndpointConfig, Result<Vec<ModelInfo>, Error>)> {
        self.runtime
            .block_on(self.inner.probe_local_ports_detailed(ports, timeout))
    }

    pub fn concurrency_report(&self) -> Vec<ConcurrencySnapshot> {
        self.inner.concurrency_report()
    }

    pub fn health_report(&self) -> HealthReport {
        self.inner.health_report()
    }

    pub fn engine(&self) -> &Engine {
        &self.inner
    }
}
