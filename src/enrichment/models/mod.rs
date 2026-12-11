mod acai;
pub mod applecider_postprocess;
mod base;
mod btsbot;
mod cider;
mod hyrax;

pub use acai::AcaiModel;
pub use applecider_postprocess::AppleCiderOutputs;
pub use base::{
    load_model, load_model_on_device, load_model_on_device_with_cpu_fallback, FusionModel,
    FusionOutputs, Model, ModelError,
};
pub use btsbot::BtsBotModel;
pub use cider::CiderFusionModel;
pub use hyrax::{
    classify_with_service, find_model_spec, HyraxInput, HyraxModelSpec, HyraxPredictError,
    HYRAX_MODELS,
};

#[cfg(all(feature = "gpu", target_os = "linux"))]
use sbpl_pso::gpu as sbpl_gpu;
#[cfg(all(feature = "gpu", target_os = "macos"))]
use sbpl_pso::gpu_metal as sbpl_gpu;
#[cfg(all(feature = "gpu", target_os = "linux"))]
use villar_pso::gpu::{GpuContext, Stream};
#[cfg(all(feature = "gpu", target_os = "macos"))]
use villar_pso::gpu_metal::GpuContext;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tracing::info;

/// Workers round-robin over sets; more workers than GPUs share a set and its stream.
const SESSIONS_PER_DEVICE: usize = 1;

/// Same list that is hashed into the enrichment set, so stamps match what was loaded.
fn model_path(field: &str) -> &'static str {
    crate::enrichment::version::ZTF_MODELS
        .iter()
        .find(|m| m.field == field)
        .map(|m| m.path)
        .unwrap_or_else(|| panic!("{field} is not declared in ZTF_MODELS"))
}

#[cfg(test)]
pub fn model_path_for_test(field: &str) -> &'static str {
    model_path(field)
}

/// ONNX models shared across all enrichment worker threads via `Arc`.
///
/// Each model is wrapped in a `Mutex` because `Session::run` requires `&mut self`.
/// Concurrent workers will serialize on the mutex, but model weights are loaded
/// only once in memory (and on GPU VRAM if using CUDA).
///
/// On Linux+GPU all sessions and `gpu_ctx` share one CUDA stream, avoiding the
/// legacy default stream's implicit cross-stream barriers. The light-curve fits
/// run on each worker's own [`FitContexts`].
///
/// Fields drop in declaration order, so `_stream` must stay last: its
/// `cudaStreamDestroy` has to run after everything that uses it.
pub struct SharedModels {
    pub acai_h: Mutex<AcaiModel>,
    pub acai_n: Mutex<AcaiModel>,
    pub acai_v: Mutex<AcaiModel>,
    pub acai_o: Mutex<AcaiModel>,
    pub acai_b: Mutex<AcaiModel>,
    pub btsbot: Mutex<BtsBotModel>,
    pub cider: Mutex<cider::CiderFusionModel>,
    /// Villar-PSO context for this device; `None` for the CPU set. Marks a GPU
    /// set, names its device, and binds threads to it in `bind_device`.
    #[cfg(feature = "gpu")]
    pub gpu_ctx: Option<GpuContext>,
    /// CUDA stream shared with the ORT sessions above. Must be dropped last
    /// — see struct-level docstring.
    #[cfg(all(feature = "gpu", target_os = "linux"))]
    _stream: Option<Stream>,
}

impl std::fmt::Debug for SharedModels {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedModels").finish_non_exhaustive()
    }
}

impl SharedModels {
    /// Load all ONNX models, optionally on a specific CUDA device. On
    /// Linux+`gpu` every session and `gpu_ctx` share one stream.
    pub fn load(device_id: Option<i32>) -> Result<Arc<Self>, ModelError> {
        info!(?device_id, "loading shared ONNX models");

        #[cfg(all(feature = "gpu", target_os = "linux"))]
        let stream: Option<Stream> = match device_id {
            Some(id) => Some(Stream::new_on_device(id).map_err(|e| {
                ModelError::Ort(ort::Error::new(format!(
                    "failed to create CUDA stream on device {}: {}",
                    id, e
                )))
            })?),
            None => None,
        };
        #[cfg(all(feature = "gpu", target_os = "linux"))]
        let stream_ptr: *mut std::ffi::c_void = stream
            .as_ref()
            .map(|s| s.as_ptr())
            .unwrap_or(std::ptr::null_mut());
        #[cfg(not(all(feature = "gpu", target_os = "linux")))]
        let stream_ptr: *mut std::ffi::c_void = std::ptr::null_mut();

        let (acai_h, acai_n, acai_v, acai_o, acai_b, btsbot, cider) = match device_id {
            Some(id) => (
                AcaiModel::new_on_device(model_path("acai_h"), id, stream_ptr)?,
                AcaiModel::new_on_device(model_path("acai_n"), id, stream_ptr)?,
                AcaiModel::new_on_device(model_path("acai_v"), id, stream_ptr)?,
                AcaiModel::new_on_device(model_path("acai_o"), id, stream_ptr)?,
                AcaiModel::new_on_device(model_path("acai_b"), id, stream_ptr)?,
                BtsBotModel::new_on_device(model_path("btsbot"), id, stream_ptr)?,
                cider::CiderFusionModel::new_on_device(model_path("cider"), id)?,
            ),
            None => (
                AcaiModel::new(model_path("acai_h"))?,
                AcaiModel::new(model_path("acai_n"))?,
                AcaiModel::new(model_path("acai_v"))?,
                AcaiModel::new(model_path("acai_o"))?,
                AcaiModel::new(model_path("acai_b"))?,
                BtsBotModel::new(model_path("btsbot"))?,
                cider::CiderFusionModel::new(model_path("cider"))?,
            ),
        };

        // Build the villar-pso GpuContext on the same device + stream.
        #[cfg(feature = "gpu")]
        let gpu_ctx: Option<GpuContext> = match device_id {
            #[cfg(target_os = "linux")]
            Some(id) => Some(GpuContext::new(id, stream_ptr).map_err(|e| {
                ModelError::Ort(ort::Error::new(format!(
                    "villar-pso GPU init failed for device {}: {}",
                    id, e
                )))
            })?),
            #[cfg(target_os = "macos")]
            Some(id) => Some(GpuContext::new(id).map_err(|e| {
                ModelError::Ort(ort::Error::new(format!(
                    "villar-pso GPU init failed for device {}: {}",
                    id, e
                )))
            })?),
            None => None,
        };

        let models = Self {
            acai_h: Mutex::new(acai_h),
            acai_n: Mutex::new(acai_n),
            acai_v: Mutex::new(acai_v),
            acai_o: Mutex::new(acai_o),
            acai_b: Mutex::new(acai_b),
            btsbot: Mutex::new(btsbot),
            cider: Mutex::new(cider),
            #[cfg(feature = "gpu")]
            gpu_ctx,
            #[cfg(all(feature = "gpu", target_os = "linux"))]
            _stream: stream,
        };

        info!("all ONNX models loaded successfully");
        Ok(Arc::new(models))
    }

    /// Bind the calling thread to this set's CUDA device; call before each batch.
    ///
    /// `cudaSetDevice` is per-thread and defaults to device 0. ORT sets it in the
    /// `PerThreadContext` ctor and `CUDAAllocator::Alloc`, but our own compute
    /// stream disables its per-`Run` `SetDeviceFn`, and `OnRunEnd` retires the
    /// context for another worker's thread to reuse without the ctor — leaving
    /// that thread on device 0 (`cudaErrorInvalidResourceHandle`). Arena growth
    /// re-binds by accident, which is why it was intermittent. Not tokio
    /// migration: each worker is its own `block_on` runtime on a fixed thread.
    pub fn bind_device(&self) -> Result<(), ModelError> {
        #[cfg(all(feature = "gpu", target_os = "linux"))]
        if let Some(ctx) = self.gpu_ctx.as_ref() {
            ctx.set_device().map_err(|e| {
                ModelError::Ort(ort::Error::new(format!(
                    "failed to bind thread to CUDA device: {}",
                    e
                )))
            })?;
        }
        Ok(())
    }
}

/// The villar-pso and sbpl-pso contexts one worker fits with. On Linux each
/// has a CUDA stream of its own, so a worker's fits overlap each other and wait
/// on no other worker's kernels or ONNX inference.
///
/// Fields drop in declaration order, so the streams must stay last.
#[cfg(feature = "gpu")]
pub struct FitContexts {
    pub villar: GpuContext,
    pub sbpl: sbpl_gpu::GpuContext,
    #[cfg(target_os = "linux")]
    _villar_stream: Stream,
    #[cfg(target_os = "linux")]
    _sbpl_stream: sbpl_gpu::Stream,
}

#[cfg(feature = "gpu")]
impl FitContexts {
    pub fn new(device_id: i32) -> Result<Self, ModelError> {
        let init_error = |what: &str, e: String| {
            ModelError::Ort(ort::Error::new(format!(
                "{what} init failed for device {device_id}: {e}"
            )))
        };
        #[cfg(target_os = "linux")]
        {
            let villar_stream = Stream::new_on_device(device_id)
                .map_err(|e| init_error("villar-pso CUDA stream", e))?;
            let sbpl_stream = sbpl_gpu::Stream::new_on_device(device_id)
                .map_err(|e| init_error("sbpl-pso CUDA stream", e))?;
            Ok(Self {
                villar: GpuContext::new(device_id, villar_stream.as_ptr())
                    .map_err(|e| init_error("villar-pso GPU", e))?,
                sbpl: sbpl_gpu::GpuContext::new(device_id, sbpl_stream.as_ptr())
                    .map_err(|e| init_error("sbpl-pso GPU", e))?,
                _villar_stream: villar_stream,
                _sbpl_stream: sbpl_stream,
            })
        }
        #[cfg(target_os = "macos")]
        Ok(Self {
            villar: GpuContext::new(device_id).map_err(|e| init_error("villar-pso GPU", e))?,
            sbpl: sbpl_gpu::GpuContext::new(device_id)
                .map_err(|e| init_error("sbpl-pso GPU", e))?,
        })
    }
}

/// Pool of model sets across multiple GPU devices (or a single CPU set).
///
/// Each device gets its own complete set of ONNX models. Workers are assigned
/// a model set via round-robin so that mutex contention is spread across devices.
/// With N devices and M workers, each device serves at most ceil(M/N) workers.
pub struct SharedModelPool {
    model_sets: Vec<Arc<SharedModels>>,
    next: AtomicUsize,
}

impl std::fmt::Debug for SharedModelPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedModelPool")
            .field("n_devices", &self.model_sets.len())
            .finish()
    }
}

impl SharedModelPool {
    /// Load models on all specified CUDA devices (one full model set per device).
    /// If `device_ids` is empty, loads a single CPU model set.
    pub fn load(device_ids: &[i32]) -> Result<Arc<Self>, ModelError> {
        let model_sets = if device_ids.is_empty() {
            info!("loading ONNX models on CPU");
            vec![SharedModels::load(None)?]
        } else {
            let mut sets = Vec::with_capacity(device_ids.len() * SESSIONS_PER_DEVICE);
            for &id in device_ids {
                for session_idx in 0..SESSIONS_PER_DEVICE {
                    info!(
                        device_id = id,
                        session_idx, "loading ONNX models on GPU device"
                    );
                    sets.push(SharedModels::load(Some(id))?);
                }
            }
            info!(
                n_devices = sets.len(),
                n_gpus = device_ids.len(),
                sessions_per_device = SESSIONS_PER_DEVICE,
                "all GPU model sets loaded successfully"
            );
            sets
        };

        Ok(Arc::new(Self {
            model_sets,
            next: AtomicUsize::new(0),
        }))
    }

    /// Get the next model set via round-robin. Call this once per worker at
    /// init time to assign each worker a device.
    pub fn next_model_set(&self) -> Arc<SharedModels> {
        let idx = self.next.fetch_add(1, Ordering::Relaxed) % self.model_sets.len();
        Arc::clone(&self.model_sets[idx])
    }

    /// Number of device-specific model sets in the pool.
    pub fn len(&self) -> usize {
        self.model_sets.len()
    }

    /// Returns true if the pool has no model sets (should never happen after construction).
    pub fn is_empty(&self) -> bool {
        self.model_sets.is_empty()
    }
}
