#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
use std::{
    ffi::CStr,
    os::raw::{c_char, c_void},
    sync::{Arc, Mutex},
};

use crate::client::{BoxFuture, CustomBackend, InferenceRequest, InferenceResponse, StreamChunk};
use crate::error::Error;
use crate::policy::Tier;
use crate::provider::ModelInfo;
#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
use crate::{client::Usage, cost::estimate_tokens, quirks::extract_json};

pub const APPLE_FM_ENDPOINT_ID: &str = "apple-foundation-models";
pub const APPLE_FM_MODEL_ID: &str = "apple-on-device";

const FALLBACK_CONTEXT_TOKENS: u64 = 4096;

/// Runtime availability reported by Apple's on-device Foundation Models framework.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppleAvailability {
    Available,
    OsTooOld,
    DeviceNotEligible,
    AppleIntelligenceNotEnabled,
    ModelNotReady,
    UnsupportedPlatform,
    SdkUnavailable,
    Unavailable,
}

impl AppleAvailability {
    pub fn is_available(self) -> bool {
        matches!(self, Self::Available)
    }
}

#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
mod ffi {
    use super::*;

    type ChunkCb = extern "C" fn(*const c_char, *mut c_void);

    extern "C" {
        pub fn kamiai_apple_fm_availability() -> i32;
        pub fn kamiai_apple_fm_context_size() -> i64;
        pub fn kamiai_apple_fm_cancel_handle_create() -> *mut c_void;
        pub fn kamiai_apple_fm_cancel_handle_cancel(ptr: *mut c_void);
        pub fn kamiai_apple_fm_cancel_handle_destroy(ptr: *mut c_void);
        pub fn kamiai_apple_fm_infer(
            request_json: *const c_char,
            cancel_handle: *mut c_void,
            chunk_cb: Option<ChunkCb>,
            chunk_user_data: *mut c_void,
            out_error_code: *mut i32,
        ) -> *mut c_char;
        pub fn kamiai_apple_fm_free_string(ptr: *mut c_char);
    }
}

#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
struct CancelHandle(*mut c_void);

#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
unsafe impl Send for CancelHandle {}
#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
unsafe impl Sync for CancelHandle {}

#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
impl CancelHandle {
    fn new() -> Self {
        Self(unsafe { ffi::kamiai_apple_fm_cancel_handle_create() })
    }

    fn cancel(&self) {
        unsafe { ffi::kamiai_apple_fm_cancel_handle_cancel(self.0) };
    }

    fn as_ptr(&self) -> *mut c_void {
        self.0
    }
}

#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
impl Drop for CancelHandle {
    fn drop(&mut self) {
        unsafe { ffi::kamiai_apple_fm_cancel_handle_destroy(self.0) };
    }
}

#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
#[derive(serde::Serialize)]
struct BridgeMessage<'a> {
    role: &'a str,
    text: &'a str,
}

#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
#[derive(serde::Serialize)]
struct BridgeRequest<'a> {
    system: &'a str,
    messages: Vec<BridgeMessage<'a>>,
    max_tokens: u32,
    json_schema: Option<String>,
    stream: bool,
}

/// Optional built-in `CustomBackend` for Apple's on-device Foundation Models on macOS 26+.
#[derive(Debug, Clone)]
pub struct AppleFoundationModelsBackend {
    availability_override: Option<AppleAvailability>,
}

impl Default for AppleFoundationModelsBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl AppleFoundationModelsBackend {
    pub fn new() -> Self {
        Self {
            availability_override: None,
        }
    }

    /// Creates a backend with a fixed availability state (useful for deterministic testing).
    pub fn with_availability_override(availability: AppleAvailability) -> Self {
        Self {
            availability_override: Some(availability),
        }
    }

    /// Queries the host OS dynamically for Apple Foundation Models availability.
    pub fn availability(&self) -> AppleAvailability {
        if let Some(ov) = self.availability_override {
            return ov;
        }
        probe_availability()
    }

    pub fn context_size(&self) -> u64 {
        probe_context_size()
    }
}

fn probe_availability() -> AppleAvailability {
    #[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
    {
        match unsafe { ffi::kamiai_apple_fm_availability() } {
            0 => AppleAvailability::Available,
            1 => AppleAvailability::OsTooOld,
            2 => AppleAvailability::DeviceNotEligible,
            3 => AppleAvailability::AppleIntelligenceNotEnabled,
            4 => AppleAvailability::ModelNotReady,
            _ => AppleAvailability::Unavailable,
        }
    }
    #[cfg(all(target_os = "macos", not(kamiai_has_apple_fm_sdk)))]
    {
        AppleAvailability::SdkUnavailable
    }
    #[cfg(not(target_os = "macos"))]
    {
        AppleAvailability::UnsupportedPlatform
    }
}

fn probe_context_size() -> u64 {
    #[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
    {
        let sz = unsafe { ffi::kamiai_apple_fm_context_size() };
        if sz > 0 {
            sz as u64
        } else {
            FALLBACK_CONTEXT_TOKENS
        }
    }
    #[cfg(not(all(target_os = "macos", kamiai_has_apple_fm_sdk)))]
    {
        FALLBACK_CONTEXT_TOKENS
    }
}

#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
extern "C" fn forward_chunk(delta: *const c_char, user_data: *mut c_void) {
    if delta.is_null() || user_data.is_null() {
        return;
    }
    let text = unsafe { CStr::from_ptr(delta) }
        .to_string_lossy()
        .into_owned();
    if text.is_empty() {
        return;
    }
    let sender = unsafe { &*(user_data as *const tokio::sync::mpsc::UnboundedSender<String>) };
    let _ = sender.send(text);
}

#[cfg(all(target_os = "macos", kamiai_has_apple_fm_sdk))]
async fn run_bridge(
    model_id: String,
    req: &InferenceRequest,
    on_chunk: Option<&mut (dyn FnMut(StreamChunk) + Send)>,
) -> Result<InferenceResponse, Error> {
    use std::ffi::CString;

    req.stop.check()?;

    let payload = BridgeRequest {
        system: &req.system,
        messages: req
            .messages
            .iter()
            .map(|m| BridgeMessage {
                role: match m.role {
                    crate::client::Role::User => "user",
                    crate::client::Role::Assistant => "assistant",
                },
                text: &m.text,
            })
            .collect(),
        max_tokens: req.max_tokens,
        json_schema: req.json_schema.as_ref().map(|v| v.to_string()),
        stream: on_chunk.is_some() && req.json_schema.is_none(),
    };
    let input_text: String = req
        .messages
        .iter()
        .map(|m| m.text.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    let input_tokens = estimate_tokens(&req.system) + estimate_tokens(&input_text);
    let json_bytes = serde_json::to_string(&payload).map_err(|e| Error::Provider {
        endpoint: APPLE_FM_ENDPOINT_ID.into(),
        status: 400,
        message: format!("failed to serialize request: {e}"),
    })?;
    let c_req = CString::new(json_bytes).map_err(|_| Error::Provider {
        endpoint: APPLE_FM_ENDPOINT_ID.into(),
        status: 400,
        message: "request JSON contained NUL byte".into(),
    })?;

    let cancel = Arc::new(CancelHandle::new());
    let cancel_for_watch = cancel.clone();
    let stop = req.stop.clone();
    let done = Arc::new(Mutex::new(false));
    let done_for_watch = done.clone();
    let watch_task = tokio::spawn(async move {
        stop.cancelled().await;
        if !*done_for_watch.lock().expect("done lock") {
            cancel_for_watch.cancel();
        }
    });
    struct WatchAbortGuard(tokio::task::JoinHandle<()>);
    impl Drop for WatchAbortGuard {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _watch_guard = WatchAbortGuard(watch_task);

    let (chunk_tx, mut chunk_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let emit_stream = on_chunk.is_some() && req.json_schema.is_none();
    let has_cb = emit_stream;
    let join_handle = tokio::task::spawn_blocking(move || -> (i32, String) {
        let mut err_code: i32 = 0;
        let user_data = if has_cb {
            (&chunk_tx as *const tokio::sync::mpsc::UnboundedSender<String>) as *mut c_void
        } else {
            std::ptr::null_mut()
        };
        let cb = if has_cb {
            Some(forward_chunk as extern "C" fn(*const c_char, *mut c_void))
        } else {
            None
        };
        let ptr = unsafe {
            ffi::kamiai_apple_fm_infer(
                c_req.as_ptr(),
                cancel.as_ptr(),
                cb,
                user_data,
                &mut err_code,
            )
        };
        let msg = if ptr.is_null() {
            String::new()
        } else {
            let s = unsafe { CStr::from_ptr(ptr) }
                .to_string_lossy()
                .into_owned();
            unsafe { ffi::kamiai_apple_fm_free_string(ptr) };
            s
        };
        drop(chunk_tx);
        (err_code, msg)
    });

    let mut cb_opt = on_chunk;
    if emit_stream {
        if let Some(cb) = cb_opt.as_deref_mut() {
            while let Some(delta) = chunk_rx.recv().await {
                cb(StreamChunk::Text(delta));
            }
        }
    }

    let (err_code, body) = join_handle.await.map_err(|e| Error::Provider {
        endpoint: APPLE_FM_ENDPOINT_ID.into(),
        status: 500,
        message: format!("bridge task failed: {e}"),
    })?;
    *done.lock().expect("done lock") = true;
    drop(_watch_guard);

    match err_code {
        0 => {
            if !emit_stream {
                if let Some(cb) = cb_opt {
                    if !body.is_empty() {
                        cb(StreamChunk::Text(body.clone()));
                    }
                }
            }
            let output_tokens = estimate_tokens(&body);
            let parsed_json = if req.json_schema.is_some() {
                Some(extract_json(&body)?)
            } else {
                None
            };
            Ok(InferenceResponse {
                text: body,
                json: parsed_json,
                usage: Usage {
                    input_tokens,
                    output_tokens,
                    cache_read_tokens: 0,
                    reasoning_tokens: None,
                },
                cost_microdollars: Some(0),
                endpoint_id: APPLE_FM_ENDPOINT_ID.into(),
                model_id,
                answered_by: None,
                was_free: true,
                stop_reason: "stop".into(),
                decision_reason: "apple on-device".into(),
            })
        }
        2 => Err(Error::ContextTooLarge {
            endpoint: APPLE_FM_ENDPOINT_ID.into(),
            model: model_id,
            message: body,
            max_window: Some(probe_context_size()),
        }),
        3 => Err(Error::RateLimited {
            endpoint: APPLE_FM_ENDPOINT_ID.into(),
            message: body,
            retry_after_ms: None,
        }),
        4 => Err(Error::Cancelled),
        5 => Err(Error::Provider {
            endpoint: APPLE_FM_ENDPOINT_ID.into(),
            status: 422,
            message: body,
        }),
        1 => Err(Error::Provider {
            endpoint: APPLE_FM_ENDPOINT_ID.into(),
            status: 503,
            message: body,
        }),
        _ => Err(Error::Provider {
            endpoint: APPLE_FM_ENDPOINT_ID.into(),
            status: 500,
            message: body,
        }),
    }
}

#[cfg(not(all(target_os = "macos", kamiai_has_apple_fm_sdk)))]
async fn run_bridge(
    _model_id: String,
    _req: &InferenceRequest,
    _on_chunk: Option<&mut (dyn FnMut(StreamChunk) + Send)>,
) -> Result<InferenceResponse, Error> {
    Err(Error::Provider {
        endpoint: APPLE_FM_ENDPOINT_ID.into(),
        status: 503,
        message: "Apple Foundation Models backend is not available on this host".into(),
    })
}

impl CustomBackend for AppleFoundationModelsBackend {
    fn id(&self) -> &str {
        APPLE_FM_ENDPOINT_ID
    }

    fn is_free(&self) -> bool {
        true
    }

    fn is_local(&self) -> bool {
        true
    }

    fn max_concurrency(&self) -> Option<usize> {
        Some(1)
    }

    fn models(&self) -> Vec<ModelInfo> {
        if !self.availability().is_available() {
            return Vec::new();
        }
        let mut info = ModelInfo::unknown(APPLE_FM_MODEL_ID);
        info.name = "Apple On-Device".into();
        info.context = Some(self.context_size());
        info.vision = Some(false);
        info.structured_output = Some(true);
        info.tier = Some(Tier::Cheap);
        vec![info]
    }

    fn infer<'a>(
        &'a self,
        model: &'a str,
        req: &'a InferenceRequest,
    ) -> BoxFuture<'a, Result<InferenceResponse, Error>> {
        let model = model.to_string();
        Box::pin(async move {
            if !self.availability().is_available() {
                return Err(Error::Provider {
                    endpoint: APPLE_FM_ENDPOINT_ID.into(),
                    status: 503,
                    message: format!(
                        "Apple Foundation Models unavailable: {:?}",
                        self.availability()
                    ),
                });
            }
            run_bridge(model, req, None).await
        })
    }

    fn infer_stream<'a>(
        &'a self,
        model: &'a str,
        req: &'a InferenceRequest,
        on_chunk: &'a mut (dyn FnMut(StreamChunk) + Send),
    ) -> BoxFuture<'a, Result<InferenceResponse, Error>> {
        let model = model.to_string();
        Box::pin(async move {
            if !self.availability().is_available() {
                return Err(Error::Provider {
                    endpoint: APPLE_FM_ENDPOINT_ID.into(),
                    status: 503,
                    message: format!(
                        "Apple Foundation Models unavailable: {:?}",
                        self.availability()
                    ),
                });
            }
            run_bridge(model, req, Some(on_chunk)).await
        })
    }
}
