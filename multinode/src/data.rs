use dandelion_commons::{
    dandelion_err, err_dandelion, DandelionError, DandelionResult, MultinodeError,
};
use hyper::{
    body::{Body, Buf, Incoming},
    service::service_fn,
    Method, Request, Response, StatusCode,
};
use log::{debug, error, trace, warn};
#[cfg(feature = "at-least-once")]
use machine_interface::composition::IoClaimId;
#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
use machine_interface::{
    composition::{
        IoCompletedOutput, IoCompletionOutcome, IoCoordinationCompletion, IoRequest, IoRequestId,
    },
    function_driver::system_driver::{
        get_system_function_output_sets,
        recovery_log::{
            accept_delivered_io_completion_record, accept_local_io_completion_record,
            format_io_completion_line, parse_io_completion_line,
        },
        IoCompletionData, IoCompletionDisposition, IoCompletionItem, IoCompletionOutputSet,
        IoCompletionRecord,
    },
};
#[cfg(feature = "exactly-once")]
use machine_interface::{
    composition::{IoResolveInput, IoResolveOutcome, IoResolveRequest},
    function_driver::system_driver::{
        recovery_log::{async_run_logging_active, recovered_io_item_locations},
        RecoveredIoOutput,
    },
};
use machine_interface::{
    composition::{RemoteData, RemoteDataClient},
    memory_domain::{
        bytes_context::BytesContext, read_only::ReadOnlyContext, Context, ContextTrait, ContextType,
    },
    DataItem, Position,
};
use prost::bytes;
#[cfg(feature = "exactly-once")]
use prost::Message;
#[cfg(feature = "at-least-once")]
use std::collections::HashMap;
#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
use std::collections::HashSet;
use std::{
    collections::{BTreeMap, VecDeque},
    convert::Infallible,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
};
#[cfg(feature = "at-least-once")]
use std::{
    io::Write,
    path::{Path, PathBuf},
};
#[cfg(feature = "exactly-once")]
use tokio::sync::watch;
#[cfg(feature = "at-least-once")]
use tokio::{fs, sync::Mutex as AsyncMutex};
use tokio::{
    net::TcpListener,
    signal::unix::SignalKind,
    sync::{Notify, OwnedSemaphorePermit, Semaphore},
};

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
#[derive(Clone, Debug, PartialEq, Eq)]
struct IoRemoteRef {
    node_id: u64,
    incarnation: u64,
    data_id: u64,
    size: usize,
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
impl IoRemoteRef {
    #[cfg(feature = "exactly-once")]
    fn from_remote(data: &RemoteData, size: usize) -> Self {
        Self {
            node_id: data.node_id,
            incarnation: data.incarnation,
            data_id: data.data_id,
            size,
        }
    }

    #[cfg(feature = "exactly-once")]
    fn into_remote(self) -> (RemoteData, usize) {
        (
            RemoteData::new(self.node_id, self.incarnation, self.data_id),
            self.size,
        )
    }

    /// Encode a `(node_id, data_id, size)` remote pointer.
    #[cfg(feature = "exactly-once")]
    fn to_proto(&self) -> crate::proto::RemoteData {
        crate::proto::RemoteData {
            node_id: self.node_id,
            data_id: self.data_id,
            size: self.size as u64,
            incarnation: self.incarnation,
        }
    }

    /// Parse a `(node_id, data_id, size)` remote pointer.
    #[cfg(feature = "exactly-once")]
    fn from_proto(data: crate::proto::RemoteData) -> Result<Self, String> {
        Ok(Self {
            node_id: data.node_id,
            incarnation: data.incarnation,
            data_id: data.data_id,
            size: usize::try_from(data.size)
                .map_err(|_| "I/O remote reference size does not fit usize".to_string())?,
        })
    }
}

#[cfg(feature = "exactly-once")]
#[derive(Debug)]
struct IoResolveWireRequest {
    key: IoRequest,
    set_index: usize,
    requester_node_id: u64,
    requester_incarnation: u64,
    original_data: Option<IoRemoteRef>,
}

#[cfg(feature = "exactly-once")]
#[derive(Debug, PartialEq, Eq)]
enum IoResolveWireResponse {
    Execute {
        input: Option<IoResolveWireInput>,
        claim_id: IoClaimId,
    },
    Completed {
        data: IoRemoteRef,
    },
    Failed(String),
    Retry,
    InputLost(String),
    Unavailable(String),
}

#[cfg(feature = "exactly-once")]
#[derive(Debug, PartialEq, Eq)]
enum IoResolveWireInput {
    Inline(Vec<u8>),
    Remote(IoRemoteRef),
}

#[cfg(feature = "exactly-once")]
#[derive(Debug)]
struct IoResolvedWireRequest {
    key: IoRequest,
    claim_id: Option<IoClaimId>,
    outputs: Result<Vec<IoRemoteRef>, String>,
}

#[cfg(feature = "exactly-once")]
#[derive(Clone, Debug, PartialEq, Eq)]
enum SharedIoResult {
    Completed(Vec<IoRemoteRef>),
    Failed(String),
    Retry,
}

#[cfg(feature = "exactly-once")]
enum IoResolutionState {
    /// A worker executes the I/O; released if that worker restarts or stays disconnected.
    Running {
        claim_id: IoClaimId,
        node_id: u64,
        incarnation: u64,
        result: watch::Sender<Option<SharedIoResult>>,
    },
    /// A result for the claim is being logged durably; never released.
    Committing {
        claim_id: IoClaimId,
        result: watch::Sender<Option<SharedIoResult>>,
    },
    Completed(Vec<IoRemoteRef>),
    Failed(String),
}

/// How the owner treats a result that a worker submits for a claim. A result is committed for
/// the current claim or when nobody holds the key, and rejected when another claim runs or a
/// different result was already committed.
#[cfg(feature = "exactly-once")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IoCommitDecision {
    Commit(IoClaimId),
    AlreadyCommitted,
    Rejected,
}

/// Local writes are assumed to succeed, so a failed one stops the node like a crash.
#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
pub(crate) fn stop_on_storage_failure(context: &str, error: &dandelion_commons::DError) -> ! {
    log::error!("{}: {}. Stopping the node.", context, error);
    std::process::abort()
}

/// Either a decision, or the result channel of a commit of the same claim that is in progress.
#[cfg(feature = "exactly-once")]
enum IoCommitStart {
    Decided(IoCommitDecision),
    InProgress(watch::Receiver<Option<SharedIoResult>>),
}

/// A started commit that is aborted when dropped unless it was finished, so a cancelled request
/// cannot leave the key committing forever.
#[cfg(feature = "exactly-once")]
struct IoCommitGuard {
    registry: ExportRegistry,
    key: Option<IoRequest>,
    claim_id: IoClaimId,
}

#[cfg(feature = "exactly-once")]
impl IoCommitGuard {
    fn new(registry: ExportRegistry, key: IoRequest, claim_id: IoClaimId) -> Self {
        Self {
            registry,
            key: Some(key),
            claim_id,
        }
    }

    fn finish(mut self, outcome: Result<Vec<IoRemoteRef>, String>) -> DandelionResult<()> {
        let key = self
            .key
            .take()
            .expect("I/O commit guard holds its key until finished");
        self.registry.finish_io_commit(key, self.claim_id, outcome)
    }
}

#[cfg(feature = "exactly-once")]
impl Drop for IoCommitGuard {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.registry.abort_io_commit(&key, self.claim_id);
        }
    }
}

#[cfg(feature = "exactly-once")]
fn io_claim_lost_error() -> dandelion_commons::DError {
    export_registry_error("I/O claim was taken over by another worker")
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
async fn run_io_commit_task<T: Send + 'static>(
    commit: impl Future<Output = DandelionResult<T>> + Send + 'static,
) -> DandelionResult<T> {
    tokio::spawn(commit)
        .await
        .unwrap_or_else(|_| Err(export_registry_error("I/O commit task stopped")))
}

#[cfg(feature = "at-least-once")]
struct NodeSession {
    incarnation: u64,
    token: u64,
    queue_lost: bool,
    // I/O stays connected until queued completions have drained.
    #[cfg(feature = "exactly-once")]
    io_connected: bool,
    #[cfg(feature = "exactly-once")]
    expired: bool,
}

#[cfg(feature = "exactly-once")]
impl NodeSession {
    fn can_finish(&self, incarnation: u64) -> bool {
        self.io_connected && self.incarnation == incarnation
    }
}

/// Formats an I/O identity for `EO-AUDIT` log lines. The exactly-once dedup benchmark
/// (benchmarks/io-dedup) joins these lines with the requests its counter service received.
#[cfg(feature = "exactly-once")]
fn audit_io_id(id: &IoRequestId) -> String {
    format!(
        "run={} path={} item={}",
        id.run_id, id.io_path, id.request_item_index
    )
}

#[cfg(feature = "exactly-once")]
fn audit_claim(claim_id: IoClaimId) -> String {
    format!("{}:{}", claim_id.owner_incarnation, claim_id.sequence)
}

/// Retries and removes the running claims held by `node_id` whose incarnation matches.
#[cfg(feature = "exactly-once")]
fn release_running_io_claims(
    io_resolutions: &mut HashMap<IoRequestId, IoResolutionState>,
    node_id: u64,
    reason: &str,
    mut matches_incarnation: impl FnMut(u64) -> bool,
) {
    io_resolutions.retain(|id, state| {
        if let IoResolutionState::Running {
            claim_id,
            node_id: running_node_id,
            incarnation,
            result,
        } = state
        {
            if *running_node_id == node_id && matches_incarnation(*incarnation) {
                log::info!(
                    "EO-AUDIT release {} node={} incarnation={} claim={} reason={}",
                    audit_io_id(id),
                    node_id,
                    incarnation,
                    audit_claim(*claim_id),
                    reason
                );
                result.send_replace(Some(SharedIoResult::Retry));
                return false;
            }
        }
        true
    });
}

fn new_incarnation() -> u64 {
    let (high, low) = dandelion_commons::RunId::now_v7().as_u64_pair();
    (high ^ low).max(1)
}

#[cfg(feature = "exactly-once")]
enum RegistryIoResolution {
    Execute(Option<IoRemoteRef>, IoClaimId),
    Wait(watch::Receiver<Option<SharedIoResult>>),
    WaitForReplay(watch::Receiver<bool>),
    Completed(IoRemoteRef),
    Failed(String),
}

#[cfg(feature = "exactly-once")]
fn proto_coordination_key(key: &IoRequest) -> Result<crate::proto::IoCoordinationKey, String> {
    Ok(crate::proto::IoCoordinationKey {
        run_id: key.id.run_id.to_string(),
        io_path: crate::util::io_path_dtop(&key.id.io_path),
        request_item_index: key.id.request_item_index as u64,
        function: crate::util::system_function_dtop(&key.function)
            .map_err(|error| error.to_string())? as i32,
        identifier: key.identifier.clone(),
        item_key: key.item_key,
    })
}

#[cfg(feature = "exactly-once")]
fn coordination_key_from_proto(key: crate::proto::IoCoordinationKey) -> Result<IoRequest, String> {
    let function = match crate::proto::SystemFunction::try_from(key.function) {
        Ok(crate::proto::SystemFunction::Http) => {
            machine_interface::function_driver::functions::SystemFunction::HTTP
        }
        Ok(crate::proto::SystemFunction::Memcached) => {
            machine_interface::function_driver::functions::SystemFunction::MEMCACHED
        }
        Err(_) => return Err(format!("Unknown I/O system function {}", key.function)),
    };
    Ok(IoRequest {
        id: machine_interface::composition::IoRequestId {
            run_id: dandelion_commons::RunId::parse_str(&key.run_id)
                .map_err(|error| format!("Invalid I/O run id: {}", error))?,
            io_path: crate::util::io_path_ptod(key.io_path),
            request_item_index: usize::try_from(key.request_item_index)
                .map_err(|_| "IO item index overflow")?,
        },
        function,
        identifier: key.identifier,
        item_key: key.item_key,
    })
}

#[cfg(feature = "exactly-once")]
fn encode_io_resolve_request(request: &IoResolveWireRequest) -> Result<Vec<u8>, String> {
    Ok(crate::proto::IoResolveRequest {
        key: Some(proto_coordination_key(&request.key)?),
        set_index: u64::try_from(request.set_index)
            .map_err(|_| "I/O resolve set_index does not fit u64".to_string())?,
        requester_node_id: request.requester_node_id,
        original_data: request.original_data.as_ref().map(IoRemoteRef::to_proto),
        requester_incarnation: request.requester_incarnation,
    }
    .encode_to_vec())
}

#[cfg(feature = "exactly-once")]
fn decode_io_resolve_request(bytes: &[u8]) -> Result<IoResolveWireRequest, String> {
    let request = crate::proto::IoResolveRequest::decode(bytes)
        .map_err(|error| format!("Invalid I/O resolve protobuf: {}", error))?;
    Ok(IoResolveWireRequest {
        key: coordination_key_from_proto(request.key.ok_or("I/O resolve missing key")?)?,
        set_index: usize::try_from(request.set_index)
            .map_err(|_| "I/O resolve set_index does not fit usize".to_string())?,
        requester_node_id: request.requester_node_id,
        requester_incarnation: request.requester_incarnation,
        original_data: request
            .original_data
            .map(IoRemoteRef::from_proto)
            .transpose()?,
    })
}

#[cfg(feature = "at-least-once")]
impl From<IoClaimId> for crate::proto::IoClaimId {
    fn from(claim: IoClaimId) -> Self {
        Self {
            owner_incarnation: claim.owner_incarnation,
            sequence: claim.sequence,
        }
    }
}

#[cfg(feature = "at-least-once")]
impl From<crate::proto::IoClaimId> for IoClaimId {
    fn from(claim: crate::proto::IoClaimId) -> Self {
        Self {
            owner_incarnation: claim.owner_incarnation,
            sequence: claim.sequence,
        }
    }
}

/// Owner-side wire encoding of `/io/resolve` replies to a remote worker.
#[cfg(feature = "exactly-once")]
fn encode_io_resolve_response(response: &IoResolveWireResponse) -> Vec<u8> {
    use crate::proto::{io_resolve_response, IoResolveExecuteNone, IoResolveRetry};

    let claim_id = match response {
        IoResolveWireResponse::Execute { claim_id, .. } => Some(*claim_id),
        _ => None,
    };
    let response = match response {
        // Winner, no input.
        IoResolveWireResponse::Execute { input: None, .. } => {
            io_resolve_response::Response::ExecuteNone(IoResolveExecuteNone {})
        }
        // Winner, input bytes inline.
        IoResolveWireResponse::Execute {
            input: Some(IoResolveWireInput::Inline(bytes)),
            ..
        } => io_resolve_response::Response::ExecuteInline(bytes.clone()),
        // Winner, fetch input from a remote ref.
        IoResolveWireResponse::Execute {
            input: Some(IoResolveWireInput::Remote(data)),
            ..
        } => io_resolve_response::Response::ExecuteRemote(data.to_proto()),
        // Already finished; output lives at this remote ref.
        IoResolveWireResponse::Completed { data } => {
            io_resolve_response::Response::Completed(data.to_proto())
        }
        // I/O failed; payload is the error string.
        IoResolveWireResponse::Failed(error) => {
            io_resolve_response::Response::Failed(error.clone())
        }
        // Transient; worker should retry.
        IoResolveWireResponse::Retry => io_resolve_response::Response::Retry(IoResolveRetry {}),
        IoResolveWireResponse::InputLost(error) => {
            io_resolve_response::Response::InputLost(error.clone())
        }
        IoResolveWireResponse::Unavailable(error) => {
            io_resolve_response::Response::Unavailable(error.clone())
        }
    };
    crate::proto::IoResolveResponse {
        response: Some(response),
        claim_id: claim_id.map(Into::into),
    }
    .encode_to_vec()
}

/// Worker-side decode of an owner's `/io/resolve` reply.
#[cfg(feature = "exactly-once")]
fn decode_io_resolve_response(bytes: &[u8]) -> Result<IoResolveWireResponse, String> {
    use crate::proto::io_resolve_response;

    let response = crate::proto::IoResolveResponse::decode(bytes)
        .map_err(|error| format!("Invalid I/O resolve response protobuf: {}", error))?;
    let claim_id = response
        .claim_id
        .map(Into::into)
        .ok_or("I/O grant missing claim ID");
    match response.response {
        // Winner, no input.
        Some(io_resolve_response::Response::ExecuteNone(_)) => Ok(IoResolveWireResponse::Execute {
            input: None,
            claim_id: claim_id?,
        }),
        // Winner, input bytes inline.
        Some(io_resolve_response::Response::ExecuteInline(bytes)) => {
            Ok(IoResolveWireResponse::Execute {
                input: Some(IoResolveWireInput::Inline(bytes)),
                claim_id: claim_id?,
            })
        }
        // Winner, fetch input from a remote ref.
        Some(io_resolve_response::Response::ExecuteRemote(data)) => {
            Ok(IoResolveWireResponse::Execute {
                input: Some(IoResolveWireInput::Remote(IoRemoteRef::from_proto(data)?)),
                claim_id: claim_id?,
            })
        }
        // Already finished; output lives at this remote ref.
        Some(io_resolve_response::Response::Completed(data)) => {
            Ok(IoResolveWireResponse::Completed {
                data: IoRemoteRef::from_proto(data)?,
            })
        }
        // I/O failed; payload is the error string.
        Some(io_resolve_response::Response::Failed(error)) => {
            Ok(IoResolveWireResponse::Failed(error))
        }
        // Transient; worker should retry.
        Some(io_resolve_response::Response::Retry(_)) => Ok(IoResolveWireResponse::Retry),
        Some(io_resolve_response::Response::InputLost(error)) => {
            Ok(IoResolveWireResponse::InputLost(error))
        }
        Some(io_resolve_response::Response::Unavailable(error)) => {
            Ok(IoResolveWireResponse::Unavailable(error))
        }
        None => Err("I/O resolve response missing oneof".to_string()),
    }
}

#[cfg(feature = "exactly-once")]
fn encode_io_resolved_request(request: &IoResolvedWireRequest) -> Result<Vec<u8>, String> {
    use crate::proto::{io_resolved_request, IoResolvedOutputs};

    let outcome = match &request.outputs {
        Ok(outputs) => io_resolved_request::Outcome::Completed(IoResolvedOutputs {
            outputs: outputs.iter().map(IoRemoteRef::to_proto).collect(),
        }),
        Err(error) => io_resolved_request::Outcome::Failed(error.clone()),
    };
    Ok(crate::proto::IoResolvedRequest {
        key: Some(proto_coordination_key(&request.key)?),
        outcome: Some(outcome),
        claim_id: request.claim_id.map(Into::into),
    }
    .encode_to_vec())
}

#[cfg(feature = "exactly-once")]
fn encode_io_release_request(key: &IoRequest, claim_id: IoClaimId) -> Result<Vec<u8>, String> {
    Ok(crate::proto::IoReleaseRequest {
        key: Some(proto_coordination_key(key)?),
        claim_id: Some(claim_id.into()),
    }
    .encode_to_vec())
}

#[cfg(feature = "exactly-once")]
fn decode_io_release_request(bytes: &[u8]) -> Result<(IoRequest, IoClaimId), String> {
    let request = crate::proto::IoReleaseRequest::decode(bytes)
        .map_err(|error| format!("Invalid I/O release protobuf: {}", error))?;
    Ok((
        coordination_key_from_proto(request.key.ok_or("I/O release missing key")?)?,
        request
            .claim_id
            .ok_or("I/O release missing claim ID")?
            .into(),
    ))
}

#[cfg(feature = "exactly-once")]
fn decode_io_resolved_request(bytes: &[u8]) -> Result<IoResolvedWireRequest, String> {
    use crate::proto::io_resolved_request;

    let request = crate::proto::IoResolvedRequest::decode(bytes)
        .map_err(|error| format!("Invalid I/O resolved protobuf: {}", error))?;
    let outputs = match request.outcome {
        Some(io_resolved_request::Outcome::Completed(completed)) => Ok(completed
            .outputs
            .into_iter()
            .map(IoRemoteRef::from_proto)
            .collect::<Result<Vec<_>, _>>()?),
        Some(io_resolved_request::Outcome::Failed(error)) => Err(error),
        None => return Err("I/O resolved message missing outcome".to_string()),
    };
    Ok(IoResolvedWireRequest {
        key: coordination_key_from_proto(request.key.ok_or("I/O resolved missing key")?)?,
        claim_id: request.claim_id.map(Into::into),
        outputs,
    })
}

/// Turn a registry election into the `/io/resolve` reply, waiting if this caller lost.
#[cfg(feature = "exactly-once")]
async fn registry_resolution_response(
    registry: &ExportRegistry,
    key: IoRequest,
    resolution: RegistryIoResolution,
    set_index: usize,
) -> DandelionResult<IoResolveWireResponse> {
    Ok(match resolution {
        // Winner: inline owner-local input bytes, or leave a remote ref.
        RegistryIoResolution::Execute(original_data, claim_id) => {
            let input = match original_data
                .map(|data| registry.inline_local_io_input(data))
                .transpose()
            {
                Ok(input) => input,
                Err(error) => {
                    registry.release_io_claim(&key, claim_id);
                    return Ok(IoResolveWireResponse::InputLost(error.to_string()));
                }
            };
            IoResolveWireResponse::Execute { input, claim_id }
        }
        // Already finished; reuse the stored output.
        RegistryIoResolution::Completed(data) => IoResolveWireResponse::Completed { data },
        RegistryIoResolution::Failed(error) => IoResolveWireResponse::Failed(error),
        RegistryIoResolution::WaitForReplay(mut replay) => {
            let _ = replay.wait_for(|complete| *complete).await;
            IoResolveWireResponse::Retry
        }
        RegistryIoResolution::Wait(mut receiver) => loop {
            // Subscribe first to avoid missing a disconnect.
            let mut disconnects = registry.io_node_disconnects.subscribe();
            if let Some(outcome) = receiver.borrow().clone() {
                break match outcome {
                    SharedIoResult::Completed(outputs) => match outputs.get(set_index).cloned() {
                        Some(data) => IoResolveWireResponse::Completed { data },
                        None => IoResolveWireResponse::Failed(format!(
                            "I/O resolution has no output set {}",
                            set_index
                        )),
                    },
                    SharedIoResult::Failed(error) => IoResolveWireResponse::Failed(error),
                    SharedIoResult::Retry => IoResolveWireResponse::Retry,
                };
            }
            if let Some(node_id) = registry.unavailable_io_holder(&key.id) {
                break IoResolveWireResponse::Unavailable(format!(
                    "I/O claim holder node {} is disconnected",
                    node_id
                ));
            }
            tokio::select! {
                changed = receiver.changed() => {
                    if changed.is_err() {
                        break IoResolveWireResponse::Failed(
                            "I/O resolution owner stopped before completion".to_string(),
                        );
                    }
                }
                _ = disconnects.changed() => {}
            }
        },
    })
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
fn completion_record(
    key: &IoRequest,
    outputs: &[IoRemoteRef],
    claim_id: Option<IoClaimId>,
) -> IoCompletionRecord {
    let set_names = get_system_function_output_sets(key.function);
    IoCompletionRecord {
        id: machine_interface::composition::IoRequestId {
            run_id: key.id.run_id,
            io_path: key.id.io_path.clone(),
            request_item_index: key.id.request_item_index,
        },
        claim_id,
        function: key.function,
        outputs: outputs
            .iter()
            .enumerate()
            .map(|(set_index, output)| IoCompletionOutputSet {
                set_index,
                set_name: set_names
                    .get(set_index)
                    .cloned()
                    .unwrap_or_else(|| format!("output_{}", set_index)),
                items: vec![IoCompletionItem {
                    identifier: key.identifier.clone(),
                    key: key.item_key,
                    location: IoCompletionData::Remote {
                        node_id: output.node_id,
                        data_id: output.data_id,
                        size: output.size,
                    },
                }],
            })
            .collect(),
    }
}

#[derive(Clone)]
struct ExportedData {
    context: Arc<Context>,
    position: Position,
}

// TODO: use a TCP socket instead of hyper then we don't need this
impl bytes::Buf for ExportedData {
    fn remaining(&self) -> usize {
        self.position.size
    }

    fn advance(&mut self, cnt: usize) {
        self.position.offset += cnt;
        self.position.size -= cnt;
    }

    fn chunk(&self) -> &[u8] {
        self.context
            .get_chunk_ref(self.position.offset, self.position.size)
            .unwrap()
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [std::io::IoSlice<'a>]) -> usize {
        let size = self.position.size;
        let offset = self.position.offset;
        let mut bytes_read = 0;
        let mut slice_index = 0;
        while bytes_read < size && slice_index < dst.len() {
            let new_chunk = self
                .context
                .get_chunk_ref(offset + bytes_read, size - bytes_read)
                .unwrap();
            dst[slice_index] = std::io::IoSlice::new(new_chunk);
            slice_index += 1;
            bytes_read += new_chunk.len();
        }
        slice_index
    }
}

struct ExportedBody {
    inner: VecDeque<ExportedData>,
}

impl ExportedBody {
    fn new_error(string: String) -> Self {
        let mut inner = VecDeque::with_capacity(1);
        let string_size = string.len();
        inner.push_back(ExportedData {
            context: Arc::new(
                ReadOnlyContext::from_boxed(string.into_bytes().into_boxed_slice()).unwrap(),
            ),
            position: Position {
                offset: 0,
                size: string_size,
            },
        });
        Self { inner }
    }

    fn new_single(data: ExportedData) -> Self {
        let mut inner = VecDeque::with_capacity(1);
        inner.push_back(data);
        Self { inner }
    }

    #[cfg(feature = "exactly-once")]
    fn from_bytes(data: Vec<u8>) -> Self {
        if data.is_empty() {
            return Self {
                inner: VecDeque::new(),
            };
        }
        let size = data.len();
        Self::new_single(ExportedData {
            context: Arc::new(ReadOnlyContext::from_boxed(data.into_boxed_slice()).unwrap()),
            position: Position { offset: 0, size },
        })
    }
}

impl hyper::body::Body for ExportedBody {
    type Data = ExportedData;
    type Error = DandelionError;
    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        std::task::Poll::Ready(
            self.inner
                .pop_front()
                .map(|data| Ok(hyper::body::Frame::data(data))),
        )
    }
}

// TODO: use composition hashid and item index to uniquely identify data to avoid
// storing multiple copies of the same data if it is used in multiple places.
// TODO: this is not optimized for concurrent access, we might want to shard the registry
// or use a more concurrent data structure to serve remote data requests in parallel
const DURABLE_DATA_ID_START: u64 = 1 << 63;
const DURABLE_FETCH_RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
#[cfg(feature = "at-least-once")]
const DURABLE_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
/// A data request that stalls is treated like an unreachable node, so that a fetch is retried.
const DATA_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
const DATA_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const UNREACHABLE_PROBE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// Allow one probe per unreachable node per interval.
#[derive(Default)]
struct UnreachableNodes(Mutex<std::collections::HashMap<u64, std::time::Instant>>);

impl UnreachableNodes {
    fn may_try(&self, node_id: u64, lost: bool) -> bool {
        let mut nodes = self.0.lock().unwrap();
        let now = std::time::Instant::now();
        match nodes.get_mut(&node_id) {
            None if lost => {
                nodes.insert(
                    node_id,
                    now + DATA_CONNECT_TIMEOUT + UNREACHABLE_PROBE_INTERVAL,
                );
                true
            }
            None => true,
            Some(retry_at) if now >= *retry_at => {
                *retry_at = now + DATA_CONNECT_TIMEOUT + UNREACHABLE_PROBE_INTERVAL;
                true
            }
            Some(_) => false,
        }
    }

    fn unreachable(&self, node_id: u64) {
        self.0.lock().unwrap().insert(
            node_id,
            std::time::Instant::now() + UNREACHABLE_PROBE_INTERVAL,
        );
    }

    fn reached(&self, node_id: u64) {
        self.0.lock().unwrap().remove(&node_id);
    }
}

/// Whether a failed fetch of a stored output may succeed once its node has recovered.
fn durable_fetch_retryable(status: reqwest::StatusCode) -> bool {
    matches!(
        status,
        reqwest::StatusCode::SERVICE_UNAVAILABLE
            | reqwest::StatusCode::BAD_GATEWAY
            | reqwest::StatusCode::GATEWAY_TIMEOUT
            | reqwest::StatusCode::TOO_MANY_REQUESTS
    )
}
#[cfg(feature = "at-least-once")]
const DURABLE_SIZE_HEADER: &str = "x-dandelion-durable-size";
#[cfg(feature = "at-least-once")]
const DURABLE_DATA_FILE_EXTENSION: &str = "data";
#[cfg(feature = "at-least-once")]
const NEXT_DURABLE_DATA_ID_FILE: &str = "next_data_id";
#[cfg(feature = "at-least-once")]
const DURABLE_DATA_ID_BLOCK_SIZE: u64 = 4096;
#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
const IO_COMPLETION_JOURNAL_FILE: &str = "io_completions.log";

#[cfg(feature = "at-least-once")]
fn export_registry_error(message: impl Into<String>) -> dandelion_commons::DError {
    dandelion_err!(DandelionError::Multinode(MultinodeError::RequestFailed(
        message.into(),
    )))
}

#[cfg(feature = "at-least-once")]
fn durable_data_path(directory: &Path, data_id: u64) -> PathBuf {
    directory.join(format!("{data_id}.{DURABLE_DATA_FILE_EXTENSION}"))
}

pub fn is_durable_data_id(data_id: u64) -> bool {
    data_id >= DURABLE_DATA_ID_START
}

#[cfg(feature = "at-least-once")]
const SYNC_CHECKPOINT_FILES: bool = cfg!(feature = "exactly-once");

#[cfg(feature = "at-least-once")]
async fn run_blocking_file_io<T: Send + 'static>(
    operation: impl FnOnce() -> DandelionResult<T> + Send + 'static,
) -> DandelionResult<T> {
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|err| export_registry_error(format!("Durable export file task failed: {}", err)))?
}

#[cfg(feature = "at-least-once")]
fn sync_directory_blocking(directory: &Path) -> DandelionResult<()> {
    std::fs::File::open(directory)
        .and_then(|directory_file| directory_file.sync_all())
        .map_err(|err| {
            export_registry_error(format!(
                "Failed to sync durable export directory {}: {}",
                directory.display(),
                err
            ))
        })
}

#[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
const BACKGROUND_CHECKPOINT_SYNC_WORKERS: usize = 4;

#[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
const BACKGROUND_CHECKPOINT_SYNC_MAX_OPEN_FILES: usize = 32;

#[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
const BACKGROUND_CHECKPOINT_SYNC_MAX_BATCH: usize = 8;

#[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
struct BackgroundCheckpointSyncState {
    files: VecDeque<(std::fs::File, PathBuf, tokio::sync::OwnedSemaphorePermit)>,
    dirs: HashSet<PathBuf>,
}

#[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
struct BackgroundCheckpointSyncer {
    state: Mutex<BackgroundCheckpointSyncState>,
    work_available: std::sync::Condvar,
    file_slots: Arc<tokio::sync::Semaphore>,
}

#[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
impl BackgroundCheckpointSyncer {
    async fn acquire_file_slot(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.file_slots
            .clone()
            .acquire_owned()
            .await
            .expect("Background checkpoint sync semaphore closed")
    }

    fn enqueue_file(
        &self,
        file: std::fs::File,
        path: PathBuf,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) {
        let mut state = self.state.lock().unwrap();
        state.files.push_back((file, path, permit));
        self.work_available.notify_one();
    }

    fn enqueue_dir(&self, dir: PathBuf) {
        let mut state = self.state.lock().unwrap();
        state.dirs.insert(dir);
        self.work_available.notify_one();
    }
}

#[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
fn background_checkpoint_syncer() -> &'static BackgroundCheckpointSyncer {
    static SYNCER: OnceLock<BackgroundCheckpointSyncer> = OnceLock::new();
    let syncer = SYNCER.get_or_init(|| BackgroundCheckpointSyncer {
        state: Mutex::new(BackgroundCheckpointSyncState {
            files: VecDeque::new(),
            dirs: HashSet::new(),
        }),
        work_available: std::sync::Condvar::new(),
        file_slots: Arc::new(tokio::sync::Semaphore::new(
            BACKGROUND_CHECKPOINT_SYNC_MAX_OPEN_FILES,
        )),
    });
    static WORKERS_STARTED: OnceLock<()> = OnceLock::new();
    WORKERS_STARTED.get_or_init(|| {
        for worker_idx in 0..BACKGROUND_CHECKPOINT_SYNC_WORKERS {
            std::thread::Builder::new()
                .name(format!("dandelion-ckpt-sync-{worker_idx}"))
                .spawn(move || loop {
                    let (files, mut dirs) = {
                        let mut state = syncer.state.lock().unwrap();
                        while state.files.is_empty() && state.dirs.is_empty() {
                            state = syncer.work_available.wait(state).unwrap();
                        }
                        let mut files = Vec::with_capacity(
                            state.files.len().min(BACKGROUND_CHECKPOINT_SYNC_MAX_BATCH),
                        );
                        while files.len() < BACKGROUND_CHECKPOINT_SYNC_MAX_BATCH {
                            if let Some(entry) = state.files.pop_front() {
                                files.push(entry);
                            } else {
                                break;
                            }
                        }
                        let dirs = std::mem::take(&mut state.dirs);
                        (files, dirs)
                    };
                    for (file, path, permit) in files {
                        if let Err(err) = file.sync_all() {
                            warn!(
                                "Background checkpoint sync failed for {}: {}",
                                path.display(),
                                err
                            );
                        } else if let Some(parent) = path.parent() {
                            dirs.insert(parent.to_path_buf());
                        }
                        drop(file);
                        drop(permit);
                    }
                    for dir in dirs {
                        if let Err(error) = sync_directory_blocking(&dir) {
                            warn!("Background checkpoint directory sync failed: {}", error);
                        }
                    }
                })
                .expect("Failed to spawn background checkpoint sync thread");
        }
    });
    syncer
}

#[cfg(feature = "at-least-once")]
fn write_atomic_file_blocking(
    path: &Path,
    contents: &[u8],
    sync: bool,
    #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
    sync_permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> DandelionResult<()> {
    let temporary_path = path.with_extension(format!(
        "{}.tmp",
        path.extension()
            .and_then(|extension| extension.to_str())
            .unwrap_or("file")
    ));
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary_path)
        .map_err(|err| {
            export_registry_error(format!(
                "Failed to create durable export file {}: {}",
                temporary_path.display(),
                err
            ))
        })?;
    file.write_all(contents).map_err(|err| {
        export_registry_error(format!(
            "Failed to write durable export file {}: {}",
            temporary_path.display(),
            err
        ))
    })?;
    if sync {
        file.sync_all().map_err(|err| {
            export_registry_error(format!(
                "Failed to sync durable export file {}: {}",
                temporary_path.display(),
                err
            ))
        })?;
    }
    std::fs::rename(&temporary_path, path).map_err(|err| {
        export_registry_error(format!(
            "Failed to install durable export file {}: {}",
            path.display(),
            err
        ))
    })?;
    #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
    if let Some(permit) = sync_permit {
        // Retain this inode even if a later journal write replaces its path.
        // Publication waits for the write and rename, but not for disk sync.
        background_checkpoint_syncer().enqueue_file(file, path.to_path_buf(), permit);
    }
    Ok(())
}

#[cfg(feature = "at-least-once")]
async fn write_checkpoint_atomic_file(path: &Path, contents: Vec<u8>) -> DandelionResult<Vec<u8>> {
    write_durable_atomic_file(path, contents, SYNC_CHECKPOINT_FILES, SYNC_CHECKPOINT_FILES).await
}

#[cfg(feature = "at-least-once")]
async fn write_durable_atomic_file(
    path: &Path,
    contents: Vec<u8>,
    sync_file: bool,
    sync_directory: bool,
) -> DandelionResult<Vec<u8>> {
    #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
    let sync_permit = if !sync_file {
        Some(background_checkpoint_syncer().acquire_file_slot().await)
    } else {
        None
    };
    let path = path.to_path_buf();
    run_blocking_file_io(move || {
        write_atomic_file_blocking(
            &path,
            &contents,
            sync_file,
            #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
            sync_permit,
        )?;
        if sync_directory {
            sync_directory_blocking(
                path.parent()
                    .expect("Durable export files always have a parent directory"),
            )?;
        }
        Ok(contents)
    })
    .await
}

#[cfg(feature = "exactly-once")]
async fn sync_checkpoint_directory(directory: &Path) -> DandelionResult<()> {
    let directory = directory.to_path_buf();
    run_blocking_file_io(move || sync_directory_blocking(&directory)).await
}

#[cfg(all(feature = "at-least-once", not(feature = "exactly-once")))]
async fn sync_checkpoint_directory(_directory: &Path) -> DandelionResult<()> {
    #[cfg(feature = "checkpointed-at-least-once")]
    {
        background_checkpoint_syncer().enqueue_dir(_directory.to_path_buf());
    }
    Ok(())
}

// reservations must survive a machine crash before
// any ID is published. Reusing a lost reservation could alias an old checkpoint.
#[cfg(feature = "at-least-once")]
async fn persist_durable_data_id_reservation(
    directory: &Path,
    reserved_until: u64,
) -> DandelionResult<()> {
    let directory = directory.to_path_buf();
    run_blocking_file_io(move || {
        let path = directory.join(NEXT_DURABLE_DATA_ID_FILE);
        write_atomic_file_blocking(
            &path,
            reserved_until.to_string().as_bytes(),
            true,
            #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
            None,
        )?;
        sync_directory_blocking(&directory)
    })
    .await
}

#[cfg(feature = "at-least-once")]
async fn reserve_durable_data_id_block(
    directory: &Path,
    first_data_id: u64,
) -> DandelionResult<u64> {
    let reserved_until = first_data_id
        .checked_add(DURABLE_DATA_ID_BLOCK_SIZE)
        .unwrap_or(u64::MAX);
    if reserved_until == first_data_id {
        return Err(export_registry_error(
            "Durable export data id space exhausted",
        ));
    }
    persist_durable_data_id_reservation(directory, reserved_until).await?;
    Ok(reserved_until)
}

#[cfg(feature = "at-least-once")]
async fn load_durable_exports(
    directory: &Path,
) -> DandelionResult<(BTreeMap<u64, ExportedData>, u64, u64)> {
    let mut durable_data = BTreeMap::new();
    let mut next_data_id = fs::read_to_string(directory.join(NEXT_DURABLE_DATA_ID_FILE))
        .await
        .ok()
        .and_then(|contents| contents.trim().parse::<u64>().ok())
        .filter(|data_id| *data_id >= DURABLE_DATA_ID_START)
        .unwrap_or(DURABLE_DATA_ID_START);

    let mut entries = fs::read_dir(directory).await.map_err(|err| {
        export_registry_error(format!(
            "Failed to read durable export directory {}: {}",
            directory.display(),
            err
        ))
    })?;
    while let Some(entry) = entries.next_entry().await.map_err(|err| {
        export_registry_error(format!(
            "Failed to inspect durable export directory {}: {}",
            directory.display(),
            err
        ))
    })? {
        let path = entry.path();
        let extension = path.extension().and_then(|extension| extension.to_str());
        if extension == Some("tmp") {
            warn!("Removing interrupted write {} left by a crash", path.display());
            if let Err(error) = fs::remove_file(&path).await {
                if error.kind() != std::io::ErrorKind::NotFound {
                    return Err(export_registry_error(format!(
                        "Failed to remove interrupted write {}: {}",
                        path.display(),
                        error
                    )));
                }
            }
            continue;
        }
        if extension != Some(DURABLE_DATA_FILE_EXTENSION) {
            continue;
        }
        let Some(data_id) = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .and_then(|stem| stem.parse::<u64>().ok())
            .filter(|data_id| *data_id >= DURABLE_DATA_ID_START)
        else {
            warn!("Ignoring invalid durable export file {}", path.display());
            continue;
        };
        let bytes = fs::read(&path).await.map_err(|err| {
            export_registry_error(format!(
                "Failed to read durable export {}: {}",
                path.display(),
                err
            ))
        })?;
        let size = bytes.len();
        durable_data.insert(
            data_id,
            ExportedData {
                context: Arc::new(ReadOnlyContext::from_boxed(bytes.into_boxed_slice())?),
                position: Position { offset: 0, size },
            },
        );
        next_data_id = next_data_id.max(
            data_id
                .checked_add(1)
                .ok_or_else(|| export_registry_error("Durable export data id space exhausted"))?,
        );
    }

    // reserve a new block of data ids
    let reserved_until = reserve_durable_data_id_block(directory, next_data_id).await?;
    Ok((durable_data, next_data_id, reserved_until))
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
#[derive(Clone)]
struct IoCompletionJournalEntry {
    record: IoCompletionRecord,
    discarded: bool,
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
impl IoCompletionJournalEntry {
    const DISCARD_PREFIX: &'static str = "discarded ";

    fn parse(line: &str) -> DandelionResult<Option<Self>> {
        let discarded_line = line.strip_prefix(Self::DISCARD_PREFIX);
        Ok(parse_io_completion_line(discarded_line.unwrap_or(line))?.map(|record| Self {
            record,
            discarded: discarded_line.is_some(),
        }))
    }

    fn format(&self) -> DandelionResult<String> {
        let line = format_io_completion_line(&self.record)?;
        if self.discarded {
            Ok(format!("{}{}", Self::DISCARD_PREFIX, line))
        } else {
            Ok(line)
        }
    }
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
async fn load_io_completion_journal(
    directory: &Path,
) -> DandelionResult<Vec<IoCompletionJournalEntry>> {
    let journal_path = directory.join(IO_COMPLETION_JOURNAL_FILE);
    let contents = match fs::read(&journal_path).await {
        Ok(contents) => contents,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => {
            return Err(export_registry_error(format!(
                "Failed to read IO completion journal {}: {}",
                journal_path.display(),
                err
            )))
        }
    };

    #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
    {
        let mut records = Vec::new();
        // Validate records independently so invalid UTF-8 in one damaged record
        // cannot prevent recovery of the remaining complete records.
        for (index, bytes) in contents.split_inclusive(|byte| *byte == b'\n').enumerate() {
            let record = bytes
                .strip_suffix(b"\n")
                .and_then(|line| std::str::from_utf8(line).ok())
                .and_then(|line| IoCompletionJournalEntry::parse(line).ok().flatten());
            if let Some(record) = record {
                records.push(record);
            } else {
                warn!(
                    "Discarding damaged or incomplete IO completion journal record {} in {}",
                    index + 1,
                    journal_path.display()
                );
            }
        }
        Ok(records)
    }

    #[cfg(not(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once"))))]
    {
        let contents = std::str::from_utf8(&contents).map_err(|err| {
            export_registry_error(format!(
                "Invalid UTF-8 in IO completion journal {}: {}",
                journal_path.display(),
                err
            ))
        })?;
        contents
            .lines()
            .map(|line| {
                IoCompletionJournalEntry::parse(line)?.ok_or_else(|| {
                    export_registry_error(format!(
                        "Invalid entry in IO completion journal {}",
                        journal_path.display()
                    ))
                })
            })
            .collect()
    }
}

#[cfg(feature = "at-least-once")]
struct DurableExportStore {
    directory: PathBuf,
    next_data_id: u64,
    reserved_until: u64,
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
struct PendingDurableExport {
    #[cfg(feature = "exactly-once")]
    run_id: dandelion_commons::RunId,
    data_ids: Vec<u64>,
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
struct PreparedDurableOutput {
    data_id: u64,
    size: usize,
    bytes: Vec<u8>,
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
struct CommittedDurableExport {
    batch_id: u64,
    references: Vec<IoRemoteRef>,
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
async fn cleanup_durable_export_files(directory: &Path, data_ids: &[u64]) -> DandelionResult<()> {
    for data_id in data_ids {
        let path = durable_data_path(directory, *data_id);
        let temporary_path = path.with_extension(format!("{DURABLE_DATA_FILE_EXTENSION}.tmp"));
        for candidate in [&temporary_path, &path] {
            match fs::remove_file(candidate).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(export_registry_error(format!(
                        "Failed to clean up durable export {}: {}",
                        candidate.display(),
                        error
                    )))
                }
            }
        }
    }
    sync_checkpoint_directory(directory).await
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
fn write_export_batch_blocking(
    directory: &Path,
    outputs: &[PreparedDurableOutput],
    sync: bool,
) -> DandelionResult<()> {
    for output in outputs {
        let path = durable_data_path(directory, output.data_id);
        write_atomic_file_blocking(
            &path,
            &output.bytes,
            sync,
            #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
            None,
        )?;
    }
    if sync {
        sync_directory_blocking(directory)?;
    }
    Ok(())
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
async fn write_export_batch(
    directory: &Path,
    outputs: Vec<PreparedDurableOutput>,
    sync: bool,
) -> DandelionResult<Vec<PreparedDurableOutput>> {
    let data_ids = outputs
        .iter()
        .map(|output| output.data_id)
        .collect::<Vec<_>>();
    #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
    let result = if !sync {
        let mut written = Vec::with_capacity(outputs.len());
        let mut err = None;
        for output in outputs {
            let permit = background_checkpoint_syncer().acquire_file_slot().await;
            let path = durable_data_path(directory, output.data_id);
            match run_blocking_file_io(move || {
                write_atomic_file_blocking(&path, &output.bytes, false, Some(permit))?;
                Ok(output)
            })
            .await
            {
                Ok(output) => written.push(output),
                Err(error) => {
                    err = Some(error);
                    break;
                }
            }
        }
        match err {
            Some(error) => Err(error),
            None => Ok(written),
        }
    } else {
        let task_directory = directory.to_path_buf();
        run_blocking_file_io(move || {
            write_export_batch_blocking(&task_directory, &outputs, sync)?;
            Ok(outputs)
        })
        .await
    };
    #[cfg(not(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once"))))]
    let result = {
        let task_directory = directory.to_path_buf();
        run_blocking_file_io(move || {
            write_export_batch_blocking(&task_directory, &outputs, sync)?;
            Ok(outputs)
        })
        .await
    };
    if result.is_err() {
        let _ = cleanup_durable_export_files(directory, &data_ids).await;
    }
    result
}

#[cfg(all(
    any(feature = "checkpointed-at-least-once", feature = "exactly-once"),
    test
))]
async fn write_durable_export_batch(
    directory: &Path,
    outputs: Vec<PreparedDurableOutput>,
) -> DandelionResult<Vec<PreparedDurableOutput>> {
    write_export_batch(directory, outputs, true).await
}

#[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
async fn write_checkpoint_export_batch(
    directory: &Path,
    outputs: Vec<PreparedDurableOutput>,
) -> DandelionResult<Vec<PreparedDurableOutput>> {
    write_export_batch(directory, outputs, SYNC_CHECKPOINT_FILES).await
}

struct ExportRegistryInner {
    next_transient_data_id: u64,
    transient_data: BTreeMap<u64, ExportedData>,
    #[cfg(feature = "at-least-once")]
    durable_data: BTreeMap<u64, ExportedData>,
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    pending_durable_exports: BTreeMap<u64, PendingDurableExport>,
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    pending_io_completions: Vec<IoCompletionJournalEntry>,
    #[cfg(all(
        any(feature = "checkpointed-at-least-once", feature = "exactly-once"),
        feature = "timestamp"
    ))]
    pending_io_completion_recorders:
        HashMap<(IoRequestId, Option<IoClaimId>), dandelion_commons::records::Recorder>,
    #[cfg(feature = "exactly-once")]
    io_resolutions: HashMap<IoRequestId, IoResolutionState>,
    #[cfg(feature = "exactly-once")]
    cancelled_io_runs: HashSet<dandelion_commons::RunId>,
    #[cfg(feature = "at-least-once")]
    node_sessions: HashMap<u64, NodeSession>,
    #[cfg(feature = "exactly-once")]
    next_io_claim_id: u64,
    #[cfg(feature = "exactly-once")]
    recovering_workers: HashSet<u64>,
    #[cfg(feature = "exactly-once")]
    recovering_runs: HashSet<dandelion_commons::RunId>,
    #[cfg(feature = "at-least-once")]
    durable_store: Option<DurableExportStore>,
}

#[derive(Clone)]
pub struct ExportRegistry {
    node_id: u64,
    incarnation: u64,
    empty_notifier: Arc<Notify>,
    inner: Arc<Mutex<ExportRegistryInner>>,
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    pending_io_completions_changed: Arc<Notify>,
    #[cfg(feature = "at-least-once")]
    durable_io_lock: Arc<AsyncMutex<()>>,
    #[cfg(feature = "exactly-once")]
    io_replay_complete: Arc<watch::Sender<bool>>,
    #[cfg(feature = "exactly-once")]
    io_node_disconnects: Arc<watch::Sender<u64>>,
}

impl ExportRegistry {
    pub fn new(node_id: u64) -> Self {
        Self {
            node_id,
            incarnation: new_incarnation(),
            empty_notifier: Arc::new(Notify::new()),
            inner: Arc::new(Mutex::new(ExportRegistryInner {
                next_transient_data_id: 0,
                transient_data: BTreeMap::new(),
                #[cfg(feature = "at-least-once")]
                durable_data: BTreeMap::new(),
                #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
                pending_durable_exports: BTreeMap::new(),
                #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
                pending_io_completions: Vec::new(),
                #[cfg(all(
                    any(feature = "checkpointed-at-least-once", feature = "exactly-once"),
                    feature = "timestamp"
                ))]
                pending_io_completion_recorders: HashMap::new(),
                #[cfg(feature = "exactly-once")]
                io_resolutions: HashMap::new(),
                #[cfg(feature = "exactly-once")]
                cancelled_io_runs: HashSet::new(),
                #[cfg(feature = "at-least-once")]
                node_sessions: HashMap::new(),
                #[cfg(feature = "exactly-once")]
                next_io_claim_id: 1,
                #[cfg(feature = "exactly-once")]
                recovering_workers: HashSet::new(),
                #[cfg(feature = "exactly-once")]
                recovering_runs: HashSet::new(),
                #[cfg(feature = "at-least-once")]
                durable_store: None,
            })),
            #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
            pending_io_completions_changed: Arc::new(Notify::new()),
            #[cfg(feature = "at-least-once")]
            durable_io_lock: Arc::new(AsyncMutex::new(())),
            #[cfg(feature = "exactly-once")]
            io_replay_complete: Arc::new(watch::Sender::new(true)),
            #[cfg(feature = "exactly-once")]
            io_node_disconnects: Arc::new(watch::Sender::new(0)),
        }
    }

    /// Opens a registry with a durable export tier rooted at `storage_root`.
    /// Each node gets its own directory so configured nodes can share a root.
    #[cfg(feature = "at-least-once")]
    pub async fn with_durable_storage(
        node_id: u64,
        storage_root: impl AsRef<Path>,
    ) -> DandelionResult<Self> {
        let directory = storage_root.as_ref().join(node_id.to_string());
        fs::create_dir_all(&directory).await.map_err(|err| {
            export_registry_error(format!(
                "Failed to create durable export directory {}: {}",
                directory.display(),
                err
            ))
        })?;

        let (durable_data, next_data_id, reserved_until) = load_durable_exports(&directory).await?;
        #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
        let pending_io_completions = load_io_completion_journal(&directory).await?;
        let registry = Self {
            node_id,
            incarnation: new_incarnation(),
            empty_notifier: Arc::new(Notify::new()),
            inner: Arc::new(Mutex::new(ExportRegistryInner {
                next_transient_data_id: 0,
                transient_data: BTreeMap::new(),
                durable_data,
                #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
                pending_durable_exports: BTreeMap::new(),
                #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
                pending_io_completions,
                #[cfg(all(
                    any(feature = "checkpointed-at-least-once", feature = "exactly-once"),
                    feature = "timestamp"
                ))]
                pending_io_completion_recorders: HashMap::new(),
                #[cfg(feature = "exactly-once")]
                io_resolutions: HashMap::new(),
                #[cfg(feature = "exactly-once")]
                cancelled_io_runs: HashSet::new(),
                #[cfg(feature = "at-least-once")]
                node_sessions: HashMap::new(),
                #[cfg(feature = "exactly-once")]
                next_io_claim_id: 1,
                #[cfg(feature = "exactly-once")]
                recovering_workers: HashSet::new(),
                #[cfg(feature = "exactly-once")]
                recovering_runs: HashSet::new(),
                durable_store: Some(DurableExportStore {
                    directory,
                    next_data_id,
                    reserved_until,
                }),
            })),
            #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
            pending_io_completions_changed: Arc::new(Notify::new()),
            durable_io_lock: Arc::new(AsyncMutex::new(())),
            #[cfg(feature = "exactly-once")]
            io_replay_complete: Arc::new(watch::Sender::new(true)),
            #[cfg(feature = "exactly-once")]
            io_node_disconnects: Arc::new(watch::Sender::new(0)),
        };
        #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
        registry.resume_io_completion_cleanup().await;
        Ok(registry)
    }

    pub fn get_node_id(&self) -> u64 {
        self.node_id
    }

    pub fn get_incarnation(&self) -> u64 {
        self.incarnation
    }

    #[cfg(all(test, feature = "exactly-once"))]
    fn begin_io_resolution(
        &self,
        key: IoRequest,
        set_index: usize,
        original_data: Option<IoRemoteRef>,
    ) -> DandelionResult<RegistryIoResolution> {
        self.begin_io_resolution_from_node(
            key,
            set_index,
            self.node_id,
            self.incarnation,
            original_data,
        )
    }

    /// Elect a winner for this I/O key, or reuse a recovered / already-finished result.
    #[cfg(feature = "exactly-once")]
    fn begin_io_resolution_from_node(
        &self,
        key: IoRequest,
        set_index: usize,
        requester_node_id: u64,
        requester_incarnation: u64,
        original_data: Option<IoRemoteRef>,
    ) -> DandelionResult<RegistryIoResolution> {
        let output_count = get_system_function_output_sets(key.function).len();
        // After restart, a durable completion must be reused instead of re-running the I/O.
        let recovered = recovered_io_item_locations(&key.id, output_count)
            .map(|outputs| {
                outputs
                    .into_iter()
                    .map(|output| match output {
                        RecoveredIoOutput::Remote { data, size } => {
                            Ok(IoRemoteRef::from_remote(&data, size))
                        }
                    })
                    .collect::<DandelionResult<Vec<_>>>()
            })
            .transpose()?;
        let mut guard = self.inner.lock().unwrap();
        let inner = &mut *guard;
        if !async_run_logging_active(key.id.run_id) {
            return Ok(RegistryIoResolution::Failed(
                "The run is finished or unknown to its owner".to_string(),
            ));
        }
        if inner.cancelled_io_runs.contains(&key.id.run_id) {
            return Ok(RegistryIoResolution::Failed(
                "I/O invocation was cancelled".to_string(),
            ));
        }
        if let Some(session) = inner.node_sessions.get(&requester_node_id) {
            if session.incarnation != requester_incarnation || session.expired {
                return Ok(RegistryIoResolution::Failed(
                    "I/O requester is no longer connected to the owner".to_string(),
                ));
            }
        }
        let recovering = inner.recovering_runs.contains(&key.id.run_id);
        match inner.io_resolutions.entry(key.id) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                if let Some(outputs) = recovered {
                    let output = outputs.get(set_index).cloned().ok_or_else(|| {
                        export_registry_error(format!(
                            "Recovered I/O completion has no output set {}",
                            set_index
                        ))
                    })?;
                    entry.insert(IoResolutionState::Completed(outputs));
                    return Ok(RegistryIoResolution::Completed(output));
                }
                if recovering {
                    return Ok(RegistryIoResolution::WaitForReplay(
                        self.io_replay_complete.subscribe(),
                    ));
                }
                // First live caller for this key wins and later callers wait on this channel.
                let claim_id = IoClaimId {
                    owner_incarnation: self.incarnation,
                    sequence: inner.next_io_claim_id,
                };
                inner.next_io_claim_id += 1;
                let (result, _) = watch::channel(None);
                log::info!(
                    "EO-AUDIT grant {} ident={} node={} incarnation={} claim={}",
                    audit_io_id(entry.key()),
                    key.identifier,
                    requester_node_id,
                    requester_incarnation,
                    audit_claim(claim_id)
                );
                entry.insert(IoResolutionState::Running {
                    claim_id,
                    node_id: requester_node_id,
                    incarnation: requester_incarnation,
                    result,
                });
                Ok(RegistryIoResolution::Execute(original_data, claim_id))
            }
            std::collections::hash_map::Entry::Occupied(entry) => match entry.get() {
                // Duplicate: subscribe until the winner publishes.
                IoResolutionState::Running { result, .. }
                | IoResolutionState::Committing { result, .. } => {
                    Ok(RegistryIoResolution::Wait(result.subscribe()))
                }
                IoResolutionState::Completed(outputs) => outputs
                    .get(set_index)
                    .cloned()
                    .map(RegistryIoResolution::Completed)
                    .ok_or_else(|| {
                        export_registry_error(format!(
                            "I/O completion has no output set {}",
                            set_index
                        ))
                    }),
                IoResolutionState::Failed(error) => {
                    Ok(RegistryIoResolution::Failed(error.clone()))
                }
            },
        }
    }

    /// Starts committing a submitted result. On `Commit` the claim is marked as committing, so it
    /// can no longer be released, until `finish_io_commit` or `abort_io_commit`. If the same claim
    /// is already being committed, waits for that commit to end and decides again.
    #[cfg(feature = "exactly-once")]
    async fn begin_io_commit(
        &self,
        key: &IoRequest,
        claim_id: Option<IoClaimId>,
        outcome: &Result<Vec<IoRemoteRef>, String>,
    ) -> DandelionResult<IoCommitDecision> {
        loop {
            match self.try_begin_io_commit(key, claim_id, outcome)? {
                IoCommitStart::Decided(decision) => return Ok(decision),
                IoCommitStart::InProgress(mut result) => {
                    let _ = result.wait_for(Option::is_some).await;
                }
            }
        }
    }

    #[cfg(feature = "exactly-once")]
    fn try_begin_io_commit(
        &self,
        key: &IoRequest,
        claim_id: Option<IoClaimId>,
        outcome: &Result<Vec<IoRemoteRef>, String>,
    ) -> DandelionResult<IoCommitStart> {
        let mut guard = self.inner.lock().unwrap();
        let inner = &mut *guard;
        if inner.cancelled_io_runs.contains(&key.id.run_id) {
            return Ok(IoCommitStart::Decided(IoCommitDecision::Rejected));
        }
        let decision = match inner.io_resolutions.get(&key.id) {
            None if outcome.is_err()
                && claim_id.is_some_and(|claim| claim.owner_incarnation != self.incarnation) =>
            {
                IoCommitDecision::Rejected
            }
            None => {
                let claim_id = claim_id.unwrap_or_else(|| {
                    let claim_id = IoClaimId {
                        owner_incarnation: self.incarnation,
                        sequence: inner.next_io_claim_id,
                    };
                    inner.next_io_claim_id += 1;
                    claim_id
                });
                let (result, _) = watch::channel(None);
                inner.io_resolutions.insert(
                    key.id.clone(),
                    IoResolutionState::Committing { claim_id, result },
                );
                IoCommitDecision::Commit(claim_id)
            }
            Some(IoResolutionState::Running {
                claim_id: running_claim,
                ..
            }) if claim_id == Some(*running_claim) => {
                let claim_id = *running_claim;
                if let Some(IoResolutionState::Running { result, .. }) =
                    inner.io_resolutions.remove(&key.id)
                {
                    inner.io_resolutions.insert(
                        key.id.clone(),
                        IoResolutionState::Committing { claim_id, result },
                    );
                }
                IoCommitDecision::Commit(claim_id)
            }
            Some(IoResolutionState::Committing {
                claim_id: committing_claim,
                result,
            }) if claim_id == Some(*committing_claim) => {
                return Ok(IoCommitStart::InProgress(result.subscribe()))
            }
            Some(IoResolutionState::Running { .. } | IoResolutionState::Committing { .. }) => {
                IoCommitDecision::Rejected
            }
            Some(IoResolutionState::Completed(outputs)) => match outcome {
                Ok(submitted) if submitted == outputs => IoCommitDecision::AlreadyCommitted,
                _ => IoCommitDecision::Rejected,
            },
            Some(IoResolutionState::Failed(_)) => match outcome {
                Err(_) => IoCommitDecision::AlreadyCommitted,
                Ok(_) => IoCommitDecision::Rejected,
            },
        };
        Ok(IoCommitStart::Decided(decision))
    }

    /// Stores the committed result and wakes the waiters.
    #[cfg(feature = "exactly-once")]
    fn finish_io_commit(
        &self,
        key: IoRequest,
        claim_id: IoClaimId,
        outcome: Result<Vec<IoRemoteRef>, String>,
    ) -> DandelionResult<()> {
        let mut inner = self.inner.lock().unwrap();
        if inner.cancelled_io_runs.contains(&key.id.run_id) {
            return Err(export_registry_error(
                "Cannot publish a cancelled I/O invocation",
            ));
        }
        match inner.io_resolutions.get(&key.id) {
            Some(IoResolutionState::Committing {
                claim_id: committing_claim,
                ..
            }) if *committing_claim == claim_id => (),
            _ => return Err(export_registry_error("I/O commit is no longer pending")),
        }
        log::info!(
            "EO-AUDIT commit {} ident={} claim={} outcome={}",
            audit_io_id(&key.id),
            key.identifier,
            audit_claim(claim_id),
            if outcome.is_ok() {
                "completed"
            } else {
                "failed"
            }
        );
        let (terminal, shared_outcome) = match outcome {
            Ok(outputs) => (
                IoResolutionState::Completed(outputs.clone()),
                SharedIoResult::Completed(outputs),
            ),
            Err(error) => (
                IoResolutionState::Failed(error.clone()),
                SharedIoResult::Failed(error),
            ),
        };
        if let Some(IoResolutionState::Committing { result, .. }) =
            inner.io_resolutions.insert(key.id, terminal)
        {
            result.send_replace(Some(shared_outcome));
        }
        Ok(())
    }

    /// Gives up a commit whose outcome was not accepted, so that waiters elect a new winner.
    #[cfg(feature = "exactly-once")]
    fn abort_io_commit(&self, key: &IoRequest, claim_id: IoClaimId) {
        let mut inner = self.inner.lock().unwrap();
        if matches!(
            inner.io_resolutions.get(&key.id),
            Some(IoResolutionState::Committing { claim_id: pending, .. }) if *pending == claim_id
        ) {
            if let Some(IoResolutionState::Committing { result, .. }) =
                inner.io_resolutions.remove(&key.id)
            {
                log::info!(
                    "EO-AUDIT release {} claim={} reason=commit-aborted",
                    audit_io_id(&key.id),
                    audit_claim(claim_id)
                );
                result.send_replace(Some(SharedIoResult::Retry));
            }
        }
    }

    #[cfg(feature = "exactly-once")]
    fn release_io_claim(&self, key: &IoRequest, claim_id: IoClaimId) {
        let mut inner = self.inner.lock().unwrap();
        if matches!(
            inner.io_resolutions.get(&key.id),
            Some(IoResolutionState::Running { claim_id: running, .. }) if *running == claim_id
        ) {
            if let Some(IoResolutionState::Running { result, .. }) =
                inner.io_resolutions.remove(&key.id)
            {
                log::info!(
                    "EO-AUDIT release {} claim={} reason=winner-release",
                    audit_io_id(&key.id),
                    audit_claim(claim_id)
                );
                result.send_replace(Some(SharedIoResult::Retry));
            }
        }
    }

    #[cfg(all(test, feature = "exactly-once"))]
    fn publish_io_resolution_inner(
        &self,
        key: IoRequest,
        claim_id: Option<IoClaimId>,
        outcome: Result<Vec<IoRemoteRef>, String>,
    ) -> DandelionResult<IoCommitDecision> {
        let IoCommitStart::Decided(decision) =
            self.try_begin_io_commit(&key, claim_id, &outcome)?
        else {
            return Err(export_registry_error(
                "I/O claim is already being committed",
            ));
        };
        if let IoCommitDecision::Commit(claim_id) = decision {
            self.finish_io_commit(key, claim_id, outcome)?;
        }
        Ok(decision)
    }

    /// Commits a result delivered by a remote worker: claim the commit, log it durably, then
    /// publish it so waiters wake.
    #[cfg(feature = "exactly-once")]
    async fn commit_delivered_io_resolution(
        &self,
        key: IoRequest,
        claim_id: Option<IoClaimId>,
        outcome: Result<Vec<IoRemoteRef>, String>,
    ) -> DandelionResult<IoCommitDecision> {
        let registry = self.clone();
        run_io_commit_task(async move {
            registry
                .run_delivered_io_commit(key, claim_id, outcome)
                .await
        })
        .await
    }

    #[cfg(feature = "exactly-once")]
    async fn run_delivered_io_commit(
        &self,
        key: IoRequest,
        claim_id: Option<IoClaimId>,
        outcome: Result<Vec<IoRemoteRef>, String>,
    ) -> DandelionResult<IoCommitDecision> {
        let decision = self.begin_io_commit(&key, claim_id, &outcome).await?;
        let IoCommitDecision::Commit(claim_id) = decision else {
            return Ok(decision);
        };
        let commit = IoCommitGuard::new(self.clone(), key.clone(), claim_id);
        // Durable log first so a restart can recover Completed instead of re-electing.
        if let Ok(outputs) = &outcome {
            let record = completion_record(&key, outputs, Some(claim_id));
            match accept_delivered_io_completion_record(&record).await {
                Ok(IoCompletionDisposition::Retain) => (),
                Ok(IoCompletionDisposition::Delete) => return Ok(IoCommitDecision::Rejected),
                Err(error) => stop_on_storage_failure(
                    &format!("Failed to log the I/O completion of {:?}", key.id),
                    &error,
                ),
            }
        }
        commit.finish(outcome)?;
        Ok(decision)
    }

    #[cfg(feature = "exactly-once")]
    async fn commit_local_io_resolution(
        &self,
        key: IoRequest,
        claim_id: Option<IoClaimId>,
        outcome: Result<Vec<IoRemoteRef>, String>,
        recorder: Option<dandelion_commons::records::Recorder>,
    ) -> DandelionResult<()> {
        let registry = self.clone();
        run_io_commit_task(async move {
            registry
                .run_local_io_commit(key, claim_id, outcome, recorder)
                .await
        })
        .await
    }

    #[cfg(feature = "exactly-once")]
    async fn run_local_io_commit(
        &self,
        key: IoRequest,
        claim_id: Option<IoClaimId>,
        outcome: Result<Vec<IoRemoteRef>, String>,
        mut recorder: Option<dandelion_commons::records::Recorder>,
    ) -> DandelionResult<()> {
        let claim_id = match self.begin_io_commit(&key, claim_id, &outcome).await? {
            IoCommitDecision::Commit(claim_id) => claim_id,
            IoCommitDecision::AlreadyCommitted => return Ok(()),
            IoCommitDecision::Rejected => {
                warn!("Coordinated I/O result was rejected, its claim was taken over");
                return Err(io_claim_lost_error());
            }
        };
        let commit = IoCommitGuard::new(self.clone(), key.clone(), claim_id);
        let Ok(outputs) = &outcome else {
            commit.finish(outcome)?;
            return Ok(());
        };
        // skip journal entry for local owner
        let record = completion_record(&key, outputs, Some(claim_id));
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoOwnerApprovalStart);
        }
        let approval = accept_local_io_completion_record(record, recorder.clone()).await;
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoOwnerApprovalEnd);
        }
        match approval {
            Ok(IoCompletionDisposition::Retain) => {
                commit.finish(outcome)
            }
            Ok(IoCompletionDisposition::Delete) => {
                drop(commit);
                warn!("Coordinated I/O result was rejected, its claim was taken over");
                Err(io_claim_lost_error())
            }
            Err(error) => stop_on_storage_failure(
                &format!("Failed to log the I/O completion of {:?}", key.id),
                &error,
            ),
        }
    }

    /// Identifies the workers that may hold outcomes for runs recovered at startup.
    #[cfg(feature = "exactly-once")]
    pub fn prepare_io_recovery(
        &self,
        workers: impl IntoIterator<Item = u64>,
        runs: impl IntoIterator<Item = dandelion_commons::RunId>,
    ) {
        let mut inner = self.inner.lock().unwrap();
        inner.recovering_workers.extend(workers);
        if !inner.recovering_workers.is_empty() {
            inner.recovering_runs.extend(runs);
            self.io_replay_complete.send_replace(false);
        }
    }

    #[cfg(feature = "exactly-once")]
    pub async fn finish_io_recovery_on_timeout(&self, timeout: std::time::Duration) {
        let mut replay = self.io_replay_complete.subscribe();
        if tokio::time::timeout(timeout, replay.wait_for(|complete| *complete))
            .await
            .is_err()
        {
            let mut inner = self.inner.lock().unwrap();
            if !inner.recovering_workers.is_empty() {
                warn!(
                    "Timed out waiting for I/O replay from {:?}",
                    inner.recovering_workers
                );
                inner.recovering_workers.clear();
                inner.recovering_runs.clear();
                self.io_replay_complete.send_replace(true);
            }
        }
    }

    #[cfg(feature = "at-least-once")]
    pub(crate) fn node_connected(&self, node_id: u64, incarnation: u64) -> (u64, Option<u64>) {
        let mut inner = self.inner.lock().unwrap();
        let previous = inner.node_sessions.get(&node_id);
        let token = previous.map_or(1, |session| session.token + 1);
        let previous_incarnation = previous
            .map(|session| session.incarnation)
            .filter(|&old| old != incarnation);
        inner.node_sessions.insert(
            node_id,
            NodeSession {
                incarnation,
                token,
                queue_lost: false,
                #[cfg(feature = "exactly-once")]
                io_connected: true,
                #[cfg(feature = "exactly-once")]
                expired: false,
            },
        );
        drop(inner);
        // A new incarnation can connect before the old connection closes.
        #[cfg(feature = "exactly-once")]
        if previous_incarnation.is_some() {
            self.io_node_disconnects
                .send_modify(|disconnects| *disconnects += 1);
        }
        (token, previous_incarnation)
    }

    #[cfg(feature = "at-least-once")]
    pub(crate) fn node_lost(&self, node_id: u64, token: u64) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(session) = inner.node_sessions.get_mut(&node_id) {
            if session.token == token {
                session.queue_lost = true;
            }
        }
    }

    #[cfg(feature = "at-least-once")]
    fn is_node_lost(&self, node_id: u64) -> bool {
        self.inner
            .lock()
            .unwrap()
            .node_sessions
            .get(&node_id)
            .is_some_and(|session| session.queue_lost)
    }

    #[cfg(not(feature = "at-least-once"))]
    fn is_node_lost(&self, _node_id: u64) -> bool {
        false
    }

    #[cfg(feature = "exactly-once")]
    pub(crate) fn complete_io_replay(&self, node_id: u64, token: u64) {
        let mut inner = self.inner.lock().unwrap();
        let Some(session) = inner
            .node_sessions
            .get(&node_id)
            .filter(|session| session.io_connected && session.token == token)
        else {
            return;
        };
        let incarnation = session.incarnation;
        release_running_io_claims(
            &mut inner.io_resolutions,
            node_id,
            "worker-restart",
            |old| old != incarnation,
        );
        if inner.recovering_workers.remove(&node_id) && inner.recovering_workers.is_empty() {
            inner.recovering_runs.clear();
            self.io_replay_complete.send_replace(true);
        }
    }

    /// Releases claims of a superseded worker incarnation after its replay deadline.
    #[cfg(feature = "exactly-once")]
    pub(crate) fn expire_previous_io_claims(&self, node_id: u64, incarnation: u64) {
        let mut inner = self.inner.lock().unwrap();
        release_running_io_claims(
            &mut inner.io_resolutions,
            node_id,
            "restart-deadline",
            |old| old == incarnation,
        );
    }

    /// Marks a worker session as disconnected. Returns false if a newer session already replaced it.
    #[cfg(feature = "exactly-once")]
    pub fn io_node_disconnected(&self, node_id: u64, token: u64) -> bool {
        let mut inner = self.inner.lock().unwrap();
        match inner.node_sessions.get_mut(&node_id) {
            Some(session) if session.token == token => {
                session.io_connected = false;
                self.io_node_disconnects
                    .send_modify(|disconnects| *disconnects += 1);
                true
            }
            _ => false,
        }
    }

    #[cfg(feature = "exactly-once")]
    fn unavailable_io_holder(&self, id: &IoRequestId) -> Option<u64> {
        let inner = self.inner.lock().unwrap();
        match inner.io_resolutions.get(id) {
            Some(IoResolutionState::Running {
                node_id,
                incarnation,
                ..
            }) if *node_id != self.node_id => inner
                .node_sessions
                .get(node_id)
                .filter(|session| !session.can_finish(*incarnation))
                .map(|_| *node_id),
            _ => None,
        }
    }

    /// Releases the worker's unfinished claims if it did not reconnect since the given session.
    #[cfg(feature = "exactly-once")]
    pub fn expire_io_node(&self, node_id: u64, token: u64) {
        let mut guard = self.inner.lock().unwrap();
        let inner = &mut *guard;
        match inner.node_sessions.get_mut(&node_id) {
            Some(session) if session.token == token && !session.io_connected => {
                session.expired = true;
            }
            _ => return,
        };
        log::info!(
            "Worker node {} did not reconnect in time, releasing its running I/O",
            node_id
        );
        release_running_io_claims(
            &mut inner.io_resolutions,
            node_id,
            "disconnect-timeout",
            |_| true,
        );
    }

    /// Owner side of a journaled worker completion delivered over the queue connection.
    #[cfg(feature = "exactly-once")]
    pub async fn accept_io_completion_delivery(
        &self,
        record: &IoCompletionRecord,
    ) -> DandelionResult<IoCompletionDisposition> {
        let item = record
            .outputs
            .iter()
            .flat_map(|output| &output.items)
            .next()
            .ok_or_else(|| export_registry_error("IO completion has no output item"))?;
        let coordination_key = IoRequest {
            id: record.id.clone(),
            function: record.function,
            identifier: item.identifier.clone(),
            item_key: item.key,
        };
        let mut outputs = record.outputs.clone();
        outputs.sort_by_key(|output| output.set_index);
        let references = outputs
            .into_iter()
            .map(|output| {
                let item = output.items.into_iter().next().ok_or_else(|| {
                    export_registry_error(format!(
                        "I/O completion output set {} is empty",
                        output.set_index
                    ))
                })?;
                match item.location {
                    IoCompletionData::Remote {
                        node_id,
                        data_id,
                        size,
                    } => Ok(IoRemoteRef {
                        node_id,
                        incarnation: 0,
                        data_id,
                        size,
                    }),
                }
            })
            .collect::<DandelionResult<Vec<_>>>()?;
        Ok(
            match self
                .commit_delivered_io_resolution(coordination_key, record.claim_id, Ok(references))
                .await?
            {
                IoCommitDecision::Commit(_) | IoCommitDecision::AlreadyCommitted => {
                    IoCompletionDisposition::Retain
                }
                IoCommitDecision::Rejected => IoCompletionDisposition::Delete,
            },
        )
    }

    #[cfg(feature = "exactly-once")]
    pub fn cancel_io_coordination(&self, run_id: dandelion_commons::RunId) -> Vec<RemoteData> {
        let mut inner = self.inner.lock().unwrap();
        inner.cancelled_io_runs.insert(run_id);
        let mut seen = HashSet::new();
        let mut outputs = inner
            .io_resolutions
            .iter()
            .filter(|(key, _)| key.run_id == run_id)
            .filter_map(|(_, state)| match state {
                IoResolutionState::Completed(references) => Some(references),
                _ => None,
            })
            .flat_map(|references| references.iter())
            .filter_map(|reference| {
                if seen.insert((reference.node_id, reference.data_id)) {
                    Some(RemoteData::new(
                        reference.node_id,
                        reference.incarnation,
                        reference.data_id,
                    ))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        inner.io_resolutions.retain(|key, _| key.run_id != run_id);
        let pending_batch_ids = inner
            .pending_durable_exports
            .iter()
            .filter_map(|(batch_id, pending)| (pending.run_id == run_id).then_some(*batch_id))
            .collect::<Vec<_>>();
        for batch_id in pending_batch_ids {
            if let Some(pending) = inner.pending_durable_exports.remove(&batch_id) {
                outputs.extend(pending.data_ids.into_iter().filter_map(|data_id| {
                    if seen.insert((self.node_id, data_id)) {
                        Some(RemoteData::durable(self.node_id, data_id))
                    } else {
                        None
                    }
                }));
            }
        }
        outputs
    }

    pub fn insert_function(
        &self,
        item: &DataItem,
        context: Arc<Context>,
        delete_sender: Option<tokio::sync::mpsc::UnboundedSender<RemoteData>>,
    ) -> RemoteData {
        let mut inner = self.inner.lock().unwrap();
        let data_id = inner.next_transient_data_id;
        inner.next_transient_data_id = inner
            .next_transient_data_id
            .checked_add(1)
            .filter(|next_id| *next_id < DURABLE_DATA_ID_START)
            .expect("Transient export data id space exhausted");
        inner.transient_data.insert(
            data_id,
            ExportedData {
                context,
                position: item.data,
            },
        );
        if let Some(delete_sender) = delete_sender {
            RemoteData::delete_on_drop(self.node_id, self.incarnation, data_id, delete_sender)
        } else {
            RemoteData::new(self.node_id, self.incarnation, data_id)
        }
    }

    /// Persists one exported item before returning its remote reference.
    /// Durable references are not configured for delete-on-drop; they remain
    /// pinned until `delete_durable_exported_data` is called explicitly.
    #[cfg(feature = "at-least-once")]
    pub async fn insert_durable_function(
        &self,
        item: &DataItem,
        context: Arc<Context>,
    ) -> DandelionResult<RemoteData> {
        let mut bytes = vec![0; item.data.size];
        context.read(item.data.offset, &mut bytes)?;

        let _io_guard = self.durable_io_lock.lock().await;
        let (data_id, directory, reservation) = {
            let inner = self.inner.lock().unwrap();
            let store = inner.durable_store.as_ref().ok_or_else(|| {
                export_registry_error(
                    "Cannot insert durable data into an in-memory-only export registry".to_string(),
                )
            })?;
            let reservation =
                (store.next_data_id >= store.reserved_until).then_some(store.next_data_id);
            (store.next_data_id, store.directory.clone(), reservation)
        };
        let new_reserved_until = match reservation {
            Some(first_data_id) => {
                Some(reserve_durable_data_id_block(&directory, first_data_id).await?)
            }
            None => None,
        };
        let next_data_id = data_id
            .checked_add(1)
            .ok_or_else(|| export_registry_error("Durable export data id space exhausted"))?;

        let data_path = durable_data_path(&directory, data_id);
        let bytes = write_checkpoint_atomic_file(&data_path, bytes).await?;
        let mut inner = self.inner.lock().unwrap();
        let store = inner
            .durable_store
            .as_mut()
            .expect("durable store disappeared");
        if let Some(reserved_until) = new_reserved_until {
            store.reserved_until = reserved_until;
        }
        store.next_data_id = next_data_id;

        let size = bytes.len();
        let persisted_context = Arc::new(ReadOnlyContext::from_boxed(bytes.into_boxed_slice())?);
        inner.durable_data.insert(
            data_id,
            ExportedData {
                context: persisted_context,
                position: Position { offset: 0, size },
            },
        );
        Ok(RemoteData::durable(self.node_id, data_id))
    }

    // Claim consecutive data ids under the mutex. files are written later without the lock
    // export registry items are only written once and then only read, or deleted
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    async fn reserve_durable_export_batch(
        &self,
        _run_id: dandelion_commons::RunId,
        output_count: usize,
    ) -> DandelionResult<(u64, PathBuf, Vec<u64>)> {
        let output_count = u64::try_from(output_count)
            .map_err(|_| export_registry_error("Too many durable outputs in one batch"))?;
        if output_count == 0 {
            return Err(export_registry_error(
                "Cannot reserve an empty durable output batch",
            ));
        }

        let _io_guard = self.durable_io_lock.lock().await;
        let (first_data_id, current_reserved_until, directory) = {
            let inner = self.inner.lock().unwrap();
            let store = inner.durable_store.as_ref().ok_or_else(|| {
                export_registry_error("Cannot reserve durable data without durable storage")
            })?;
            (
                store.next_data_id,
                store.reserved_until,
                store.directory.clone(),
            )
        };
        let next_data_id = first_data_id
            .checked_add(output_count)
            .ok_or_else(|| export_registry_error("Durable export data id space exhausted"))?;
        // Persist a new range of ids so a crash cannot reuse these ids.
        let new_reserved_until = if next_data_id > current_reserved_until {
            let mut reserved_until = current_reserved_until;
            while reserved_until < next_data_id {
                let expanded = reserved_until
                    .checked_add(DURABLE_DATA_ID_BLOCK_SIZE)
                    .unwrap_or(u64::MAX);
                if expanded == reserved_until {
                    return Err(export_registry_error(
                        "Durable export data id space exhausted",
                    ));
                }
                reserved_until = expanded;
            }
            persist_durable_data_id_reservation(&directory, reserved_until).await?;
            Some(reserved_until)
        } else {
            None
        };
        let mut inner = self.inner.lock().unwrap();
        let store = inner
            .durable_store
            .as_mut()
            .expect("durable store disappeared");
        if let Some(reserved_until) = new_reserved_until {
            store.reserved_until = reserved_until;
        }
        store.next_data_id = next_data_id;
        let data_ids = (first_data_id..next_data_id).collect::<Vec<_>>();
        inner.pending_durable_exports.insert(
            first_data_id,
            PendingDurableExport {
                #[cfg(feature = "exactly-once")]
                run_id: _run_id,
                data_ids: data_ids.clone(),
            },
        );
        Ok((first_data_id, directory, data_ids))
    }

    /// Drop a reservation after a failed persist; allocated ids are not reused in this process.
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    fn discard_durable_export_batch(&self, batch_id: u64) {
        self.inner
            .lock()
            .unwrap()
            .pending_durable_exports
            .remove(&batch_id);
    }

    /// Drop a reservation after the batch is fully published or acknowledged.
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    fn finish_durable_export_batch(&self, batch_id: u64) {
        self.discard_durable_export_batch(batch_id);
    }

    /// Install already-written files into `durable_data` so they can be served over `/data/`.
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    fn commit_durable_export_batch(
        &self,
        batch_id: u64,
        outputs: Vec<PreparedDurableOutput>,
    ) -> DandelionResult<CommittedDurableExport> {
        let mut committed_outputs = Vec::with_capacity(outputs.len());
        for output in outputs {
            let context = Arc::new(ReadOnlyContext::from_boxed(
                output.bytes.into_boxed_slice(),
            )?);
            committed_outputs.push((output.data_id, output.size, context));
        }
        let mut inner = self.inner.lock().unwrap();
        let pending = inner
            .pending_durable_exports
            .get(&batch_id)
            .ok_or_else(|| export_registry_error("Durable output reservation disappeared"))?;
        let output_ids = committed_outputs
            .iter()
            .map(|(data_id, _, _)| *data_id)
            .collect::<Vec<_>>();
        if output_ids != pending.data_ids {
            return Err(export_registry_error(
                "Durable output reservation does not match persisted outputs",
            ));
        }
        let mut references = Vec::with_capacity(committed_outputs.len());
        for (data_id, size, context) in committed_outputs {
            inner.durable_data.insert(
                data_id,
                ExportedData {
                    context,
                    position: Position { offset: 0, size },
                },
            );
            references.push(IoRemoteRef {
                node_id: self.node_id,
                incarnation: 0,
                data_id,
                size,
            });
        }
        Ok(CommittedDurableExport {
            batch_id,
            references,
        })
    }

    /// Persist all outputs of one logical I/O without holding the registry lock during file I/O.
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    async fn insert_durable_outputs_async(
        &self,
        run_id: dandelion_commons::RunId,
        outputs: Vec<IoCompletedOutput>,
        recorder: Option<dandelion_commons::records::Recorder>,
    ) -> DandelionResult<CommittedDurableExport> {
        self.insert_outputs_async(run_id, outputs, recorder).await
    }

    #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
    async fn insert_checkpoint_outputs_async(
        &self,
        run_id: dandelion_commons::RunId,
        outputs: Vec<IoCompletedOutput>,
        recorder: Option<dandelion_commons::records::Recorder>,
    ) -> DandelionResult<CommittedDurableExport> {
        self.insert_outputs_async(run_id, outputs, recorder).await
    }

    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    async fn insert_outputs_async(
        &self,
        run_id: dandelion_commons::RunId,
        outputs: Vec<IoCompletedOutput>,
        mut recorder: Option<dandelion_commons::records::Recorder>,
    ) -> DandelionResult<CommittedDurableExport> {
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoOutputCopyStart);
        }
        let mut output_bytes = Vec::with_capacity(outputs.len());
        for output in outputs {
            let size = output.item.data.size;
            let mut bytes = vec![0; size];
            output.context.read(output.item.data.offset, &mut bytes)?;
            output_bytes.push((size, bytes));
        }
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoOutputCopyEnd);
            recorder.record(dandelion_commons::records::RecordPoint::IoExportRegistryLockWaitStart);
        }

        // reserve a batch of data ids
        let (batch_id, directory, data_ids) = self
            .reserve_durable_export_batch(run_id, output_bytes.len())
            .await?;
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoExportRegistryLockWaitEnd);
        }
        // prepare the outputs for writing
        let prepared = data_ids
            .iter()
            .copied()
            .zip(output_bytes)
            .map(|(data_id, (size, bytes))| PreparedDurableOutput {
                data_id,
                size,
                bytes,
            })
            .collect::<Vec<_>>();

        let cleanup_directory = directory.clone();
        let cleanup_ids = data_ids.clone();
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoFilePersistenceStart);
        }
        let write_result = write_checkpoint_export_batch(&directory, prepared).await;
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoFilePersistenceEnd);
        }
        let prepared = match write_result {
            Ok(prepared) => prepared,
            Err(error) => {
                self.discard_durable_export_batch(batch_id);
                return Err(error);
            }
        };

        // commit the outputs to the export registry
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoRegistryCommitStart);
        }
        let committed = self.commit_durable_export_batch(batch_id, prepared);
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoRegistryCommitEnd);
        }
        match committed {
            Ok(references) => Ok(references),
            Err(error) => {
                self.discard_durable_export_batch(batch_id);
                let _ = cleanup_durable_export_files(&cleanup_directory, &cleanup_ids).await;
                Err(error)
            }
        }
    }

    /// Records a completion so delivery can be retried after a worker or connection failure.
    /// Returns `true` when a new logical completion was appended and `false` for a duplicate.
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    pub async fn append_io_completion_record(
        &self,
        record: &IoCompletionRecord,
        mut recorder: Option<dandelion_commons::records::Recorder>,
    ) -> DandelionResult<bool> {
        let _io_guard = self.durable_io_lock.lock().await;
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoJournalLockWaitStart);
        }
        let record_key = record.request_id()?;
        let (journal_path, pending_io_completions) = {
            let inner = self.inner.lock().unwrap();
            if let Some(recorder) = recorder.as_mut() {
                recorder.record(dandelion_commons::records::RecordPoint::IoJournalLockWaitEnd);
            }
            let store = inner.durable_store.as_ref().ok_or_else(|| {
                export_registry_error(
                    "Cannot journal an IO completion in an in-memory-only export registry",
                )
            })?;
            let journal_path = store.directory.join(IO_COMPLETION_JOURNAL_FILE);
            if let Some(recorder) = recorder.as_mut() {
                recorder.record(dandelion_commons::records::RecordPoint::IoJournalScanStart);
            }
            // Already queued for delivery; caller should drop duplicate exports.
            for pending in &inner.pending_io_completions {
                if pending.record.request_id()? == record_key
                    && pending.record.claim_id == record.claim_id
                {
                    if let Some(recorder) = recorder.as_mut() {
                        recorder.record(dandelion_commons::records::RecordPoint::IoJournalScanEnd);
                    }
                    return Ok(false);
                }
            }
            if let Some(recorder) = recorder.as_mut() {
                recorder.record(dandelion_commons::records::RecordPoint::IoJournalScanEnd);
            }
            // Rewrite the whole journal: append is not crash-safe without rewriting.
            let mut pending_io_completions = inner.pending_io_completions.clone();
            pending_io_completions.push(IoCompletionJournalEntry {
                record: record.clone(),
                discarded: false,
            });
            (journal_path, pending_io_completions)
        };
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoPayloadEncodeStart);
        }
        let serialization_result = pending_io_completions
            .iter()
            .map(IoCompletionJournalEntry::format)
            .collect::<DandelionResult<String>>();
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoPayloadEncodeEnd);
        }
        let journal_contents = serialization_result?;
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoJournalStart);
            recorder.record(dandelion_commons::records::RecordPoint::IoJournalWriteStart);
        }
        let write_result =
            write_checkpoint_atomic_file(&journal_path, journal_contents.into_bytes()).await;
        if let Some(recorder) = recorder.as_mut() {
            recorder.record(dandelion_commons::records::RecordPoint::IoJournalWriteEnd);
            recorder.record(dandelion_commons::records::RecordPoint::IoJournalEnd);
        }
        write_result?;
        // Only update memory after the replacement journal is installed.
        let mut inner = self.inner.lock().unwrap();
        inner.pending_io_completions = pending_io_completions;
 
        #[cfg(all(
            feature = "checkpointed-at-least-once",
            not(feature = "exactly-once"),
            feature = "timestamp"
        ))]
        if let Some(recorder) = recorder {
            inner
                .pending_io_completion_recorders
                .insert((record_key, record.claim_id), recorder);
        }
        drop(inner);
        // Wake the queue delivery loop so it can send this record to the owner.
        self.pending_io_completions_changed.notify_one();
        Ok(true)
    }

    #[cfg(feature = "exactly-once")]
    pub(crate) async fn lock_pending_io_completions(
        &self,
    ) -> (tokio::sync::OwnedMutexGuard<()>, Vec<IoCompletionRecord>) {
        let guard = self.durable_io_lock.clone().lock_owned().await;
        (guard, self.pending_io_completion_records())
    }

    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    pub fn pending_io_completion_records(&self) -> Vec<IoCompletionRecord> {
        self.inner
            .lock()
            .unwrap()
            .pending_io_completions
            .iter()
            .filter(|entry| !entry.discarded)
            .map(|entry| entry.record.clone())
            .collect()
    }

    #[cfg(all(
        any(feature = "checkpointed-at-least-once", feature = "exactly-once"),
        feature = "timestamp"
    ))]
    pub fn pending_io_completion_recorder(
        &self,
        completion_key: &IoRequestId,
        claim_id: Option<IoClaimId>,
    ) -> Option<dandelion_commons::records::Recorder> {
        self.inner
            .lock()
            .unwrap()
            .pending_io_completion_recorders
            .get(&(completion_key.clone(), claim_id))
            .cloned()
    }

    #[cfg(all(
        any(feature = "checkpointed-at-least-once", feature = "exactly-once"),
        feature = "timestamp"
    ))]
    pub fn take_pending_io_completion_recorder(
        &self,
        completion_key: &IoRequestId,
        claim_id: Option<IoClaimId>,
    ) -> Option<dandelion_commons::records::Recorder> {
        self.inner
            .lock()
            .unwrap()
            .pending_io_completion_recorders
            .remove(&(completion_key.clone(), claim_id))
    }

    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    pub async fn wait_for_pending_io_completions(&self) {
        self.pending_io_completions_changed.notified().await;
    }

    /// Removes the journal entry while preserving the outputs accepted by the owner.
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    pub async fn acknowledge_io_completion(
        &self,
        completion_key: &IoRequestId,
        claim_id: Option<IoClaimId>,
    ) -> DandelionResult<bool> {
        self.apply_io_completion_ack(completion_key, claim_id, IoCompletionDisposition::Retain)
            .await
    }

    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    pub async fn apply_io_completion_ack(
        &self,
        completion_key: &IoRequestId,
        claim_id: Option<IoClaimId>,
        disposition: IoCompletionDisposition,
    ) -> DandelionResult<bool> {
        let applied = self
            .apply_io_completion_acks(vec![(completion_key.clone(), claim_id, disposition)])
            .await?;
        Ok(applied > 0)
    }

    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    pub async fn apply_io_completion_acks(
        &self,
        acks: Vec<(IoRequestId, Option<IoClaimId>, IoCompletionDisposition)>,
    ) -> DandelionResult<usize> {
        if acks.is_empty() {
            return Ok(0);
        }
        let registry = self.clone();
        run_io_commit_task(async move { registry.apply_io_completion_acks_inner(acks).await })
            .await
    }

    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    async fn apply_io_completion_acks_inner(
        &self,
        acks: Vec<(IoRequestId, Option<IoClaimId>, IoCompletionDisposition)>,
    ) -> DandelionResult<usize> {
        let _io_guard = self.durable_io_lock.lock().await;
        let (journal_path, mut entries) = {
            let inner = self.inner.lock().unwrap();
            if inner.pending_io_completions.is_empty() {
                return Ok(0);
            }
            let store = inner.durable_store.as_ref().ok_or_else(|| {
                export_registry_error("Cannot acknowledge an IO completion without durable storage")
            })?;
            (
                store.directory.join(IO_COMPLETION_JOURNAL_FILE),
                inner.pending_io_completions.clone(),
            )
        };

        let mut matched_indices = Vec::new();
        let mut matched_set = HashSet::new();
        let mut needs_durable_discard_mark = false;
        for (completion_key, claim_id, disposition) in &acks {
            if let Some(index) = entries.iter().position(|entry| {
                entry.record.claim_id == *claim_id && entry.record.id == *completion_key
            }) {
                if !entries[index].discarded && *disposition == IoCompletionDisposition::Delete {
                    entries[index].discarded = true;
                    needs_durable_discard_mark = true;
                }
                if matched_set.insert(index) {
                    matched_indices.push(index);
                }
            }
        }
        if matched_indices.is_empty() {
            return Ok(0);
        }

        if needs_durable_discard_mark {
            // A crash after this write leaves entries for cleanup, never ones for replay.
            self.replace_io_completion_journal(&journal_path, entries.clone(), true)
                .await?;
        }

        // Remove matched entries from highest index down so indices stay valid.
        matched_indices.sort_unstable_by(|a, b| b.cmp(a));
        let mut removed_entries = Vec::with_capacity(matched_indices.len());
        for index in matched_indices {
            removed_entries.push(entries.remove(index));
        }

        let mut deleted_any = false;
        for entry in &removed_entries {
            if entry.discarded {
                for item in entry
                    .record
                    .outputs
                    .iter()
                    .flat_map(|output| output.items.iter())
                {
                    let IoCompletionData::Remote {
                        node_id, data_id, ..
                    } = item.location;
                    if node_id == self.node_id {
                        self.delete_durable_exported_data_locked(data_id).await?;
                        deleted_any = true;
                    }
                }
            }
        }
        if deleted_any && !SYNC_CHECKPOINT_FILES {
            let directory = journal_path.parent().unwrap().to_path_buf();
            run_blocking_file_io(move || sync_directory_blocking(&directory)).await?;
        }

        // A lost removal only causes a redelivery, so the directory needs no sync.
        self.replace_io_completion_journal(&journal_path, entries, false)
            .await?;

        #[cfg(feature = "timestamp")]
        {
            let mut inner = self.inner.lock().unwrap();
            for entry in &removed_entries {
                inner
                    .pending_io_completion_recorders
                    .remove(&(entry.record.id.clone(), entry.record.claim_id));
            }
        }
        Ok(removed_entries.len())
    }

    /// Called with the durable I/O lock held.
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    async fn replace_io_completion_journal(
        &self,
        path: &Path,
        entries: Vec<IoCompletionJournalEntry>,
        durable: bool,
    ) -> DandelionResult<()> {
        let contents = entries
            .iter()
            .map(IoCompletionJournalEntry::format)
            .collect::<DandelionResult<String>>()?;
        write_durable_atomic_file(
            path,
            contents.into_bytes(),
            durable || SYNC_CHECKPOINT_FILES,
            durable,
        )
        .await?;
        self.inner.lock().unwrap().pending_io_completions = entries;
        Ok(())
    }

    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    async fn resume_io_completion_cleanup(&self) {
        let discarded = self
            .inner
            .lock()
            .unwrap()
            .pending_io_completions
            .iter()
            .filter(|entry| entry.discarded)
            .map(|entry| (entry.record.id.clone(), entry.record.claim_id))
            .collect::<Vec<_>>();
        for (key, claim_id) in discarded {
            if let Err(error) = self
                .apply_io_completion_ack(&key, claim_id, IoCompletionDisposition::Delete)
                .await
            {
                warn!("Could not finish cleaning up discarded I/O output: {}", error);
            }
        }
    }

    fn get_exported_data(&self, data_id: u64) -> DandelionResult<ExportedData> {
        debug!(
            "Fetching exported data: node_id={}, data_id={}",
            self.node_id, data_id
        );

        let inner = self.inner.lock().unwrap();
        let exported = inner.transient_data.get(&data_id);
        #[cfg(feature = "at-least-once")]
        let exported = exported.or_else(|| inner.durable_data.get(&data_id));
        match exported {
            Some(exported_data) => Ok(exported_data.clone()),
            None => err_dandelion!(DandelionError::Multinode(MultinodeError::RequestFailed(
                format!("Unknown remote data id {}", data_id),
            ))),
        }
    }

    fn get_multiple_data(&self, data_ids: Vec<u64>) -> DandelionResult<VecDeque<ExportedData>> {
        debug!(
            "Fetching exported data: node_id={}, data_ids={:?}",
            self.node_id, data_ids
        );
        let mut result_data = VecDeque::with_capacity(data_ids.len());
        let inner = self.inner.lock().unwrap();
        for data_id in data_ids {
            let exported = inner.transient_data.get(&data_id);
            #[cfg(feature = "at-least-once")]
            let exported = exported.or_else(|| inner.durable_data.get(&data_id));
            match exported {
                Some(context) => result_data.push_back(context.clone()),
                None => {
                    return err_dandelion!(DandelionError::Multinode(
                        MultinodeError::RequestFailed(format!(
                            "Unknown remote data id {}",
                            data_id
                        ),)
                    ));
                }
            };
        }

        Ok(result_data)
    }

    pub async fn delete_exported_data(&self, data_id: u64) -> DandelionResult<()> {
        debug!(
            "Deleting exported data: node_id={}, data_id={}",
            self.node_id, data_id
        );
        #[cfg(feature = "at-least-once")]
        if is_durable_data_id(data_id) {
            return self.delete_durable_exported_data(data_id).await;
        }

        let mut inner = self.inner.lock().unwrap();
        let Some(_) = inner.transient_data.remove(&data_id) else {
            return err_dandelion!(DandelionError::Multinode(MultinodeError::RequestFailed(
                format!("Unknown remote data id {}", data_id),
            )));
        };
        if inner.transient_data.is_empty() {
            self.empty_notifier.notify_waiters();
        }
        Ok(())
    }

    /// Deletes exported data when it is still present.
    ///
    /// Cancellation cleanup can race with the regular deletion of a remote reference, so a
    /// missing entry means the requested cleanup has already happened rather than being an error.
    pub fn delete_exported_data_if_present(&self, data_id: u64) -> DandelionResult<bool> {
        debug!(
            "Deleting exported data if present: node_id={}, data_id={}",
            self.node_id, data_id
        );
        let mut inner = self.inner.lock().unwrap();
        let removed = inner.transient_data.remove(&data_id).is_some();
        if removed && inner.transient_data.is_empty() {
            self.empty_notifier.notify_waiters();
        }
        Ok(removed)
    }

    /// Explicitly releases a durable export. Missing exports are treated as already deleted so
    /// delayed or duplicate reference-drop messages remain idempotent.
    #[cfg(feature = "at-least-once")]
    pub async fn delete_durable_exported_data(&self, data_id: u64) -> DandelionResult<()> {
        let _io_guard = self.durable_io_lock.lock().await;
        self.delete_durable_exported_data_locked(data_id).await
    }

    #[cfg(feature = "at-least-once")]
    async fn delete_durable_exported_data_locked(&self, data_id: u64) -> DandelionResult<()> {
        debug!(
            "Deleting durable exported data: node_id={}, data_id={}",
            self.node_id, data_id
        );
        let (data_path, directory) = {
            let inner = self.inner.lock().unwrap();
            if !inner.durable_data.contains_key(&data_id) {
                debug!(
                    "Durable exported data was already deleted: node_id={}, data_id={}",
                    self.node_id, data_id
                );
                return Ok(());
            }
            let store = inner.durable_store.as_ref().ok_or_else(|| {
                export_registry_error("Durable export registry storage is unavailable".to_string())
            })?;
            (
                durable_data_path(&store.directory, data_id),
                store.directory.clone(),
            )
        };
        if let Err(error) = fs::remove_file(&data_path).await {
            if error.kind() != std::io::ErrorKind::NotFound {
                return Err(export_registry_error(format!(
                    "Failed to delete durable export {}: {}",
                    data_path.display(),
                    error
                )));
            }
        }
        sync_checkpoint_directory(&directory).await?;
        let mut inner = self.inner.lock().unwrap();
        inner.durable_data.remove(&data_id);
        Ok(())
    }

    /// Drops all transient exported data. Used when the connection to the node that manages
    /// these contexts is lost. Coordinated outputs are durable and survive reconnects.
    /// NOTE: We currently assume a centralized scheduler that owns the data. If this assumption
    ///       changes we need to update this function to consider to which master owns the data.
    pub fn clear_exported_data(&self) {
        let mut inner = self.inner.lock().unwrap();
        let before = inner.transient_data.len();
        inner.transient_data.clear();
        let cleared = before - inner.transient_data.len();
        if cleared > 0 {
            debug!("Cleared {} transient exported data contexts", cleared);
        }
        self.empty_notifier.notify_waiters();
    }

    fn is_current_reference(&self, incarnation: u64, data_id: u64) -> bool {
        is_durable_data_id(data_id) || incarnation == self.incarnation
    }

    fn check_reference(&self, incarnation: u64, data_id: u64) -> DandelionResult<()> {
        if self.is_current_reference(incarnation, data_id) {
            return Ok(());
        }
        err_dandelion!(DandelionError::Multinode(MultinodeError::DataLost(
            format!(
                "Data {} belongs to incarnation {} of node {}, which is now incarnation {}",
                data_id, incarnation, self.node_id, self.incarnation
            )
        )))
    }

    pub fn fetch_context(&self, data_id: u64) -> DandelionResult<(Arc<Context>, Position)> {
        #[cfg(feature = "at-least-once")]
        if is_durable_data_id(data_id) && self.durable_data_size(data_id).is_none() {
            return err_dandelion!(DandelionError::Multinode(MultinodeError::DataLost(
                format!("Unknown durable data id {}", data_id)
            )));
        }
        let exported_data = self.get_exported_data(data_id)?;
        Ok((exported_data.context, exported_data.position))
    }

    #[cfg(feature = "at-least-once")]
    pub fn durable_data_size(&self, data_id: u64) -> Option<usize> {
        self.inner
            .lock()
            .unwrap()
            .durable_data
            .get(&data_id)
            .map(|exported| exported.position.size)
    }

    /// A future that completes the next time the export registry has no transient items in it.
    pub async fn empty(&self) {
        // First take the notified, so we cannot miss any wakeups between release of the mutex and awaiting.
        let notified = self.empty_notifier.notified();
        // Check first if already empty, only need to wait if not.
        if self.inner.lock().unwrap().transient_data.is_empty() {
            return;
        };
        notified.await;
    }

    #[cfg(feature = "exactly-once")]
    fn inline_local_io_input(&self, data: IoRemoteRef) -> DandelionResult<IoResolveWireInput> {
        if data.node_id != self.node_id {
            return Ok(IoResolveWireInput::Remote(data));
        }
        self.check_reference(data.incarnation, data.data_id)?;
        let exported = self.get_exported_data(data.data_id)?;
        if exported.position.size != data.size {
            return Err(export_registry_error(format!(
                "I/O resolve input size mismatch for data {}: reference {}, export {}",
                data.data_id, data.size, exported.position.size
            )));
        }
        let mut bytes = vec![0; exported.position.size];
        exported
            .context
            .read(exported.position.offset, &mut bytes)?;
        Ok(IoResolveWireInput::Inline(bytes))
    }
}

pub struct HttpRemoteDataClient {
    node_map: BTreeMap<u64, String>,
    local_registry: ExportRegistry,
    client: reqwest::Client,
    /// Separate from `client`, whose /resolve requests wait for the winner without a timeout.
    data_client: reqwest::Client,
    unreachable_nodes: UnreachableNodes,
}

impl HttpRemoteDataClient {
    pub fn new(node_map: BTreeMap<u64, String>, local_registry: ExportRegistry) -> Self {
        Self {
            node_map,
            local_registry,
            client: Self::with_peer_failure_detection(reqwest::Client::builder())
                .build()
                .expect("Failed to build the I/O coordination client"),
            data_client: Self::with_peer_failure_detection(reqwest::Client::builder())
                .connect_timeout(DATA_CONNECT_TIMEOUT)
                .read_timeout(DATA_READ_TIMEOUT)
                .build()
                .expect("Failed to build the remote data client"),
            unreachable_nodes: UnreachableNodes::default(),
        }
    }

    #[cfg(feature = "at-least-once")]
    fn with_peer_failure_detection(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        builder
            .tcp_keepalive(std::time::Duration::from_secs(5))
            .tcp_keepalive_interval(std::time::Duration::from_secs(2))
            .tcp_keepalive_retries(3)
    }

    #[cfg(not(feature = "at-least-once"))]
    fn with_peer_failure_detection(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        builder
    }

    fn remote_data_url(&self, node_id: u64) -> DandelionResult<String> {
        let address =
            self.node_map
                .get(&node_id)
                .ok_or(dandelion_err!(DandelionError::Multinode(
                    MultinodeError::ConfigError(format!(
                        "No data server configured for node {}",
                        node_id
                    ))
                )))?;
        let base_url = if address.starts_with("http://") || address.starts_with("https://") {
            address.clone()
        } else {
            format!("http://{}", address)
        };
        Ok(format!("{}/data/", base_url.trim_end_matches('/'),))
    }

    #[cfg(feature = "exactly-once")]
    fn io_url(&self, node_id: u64, operation: &str) -> DandelionResult<String> {
        let address =
            self.node_map
                .get(&node_id)
                .ok_or(dandelion_err!(DandelionError::Multinode(
                    MultinodeError::ConfigError(format!(
                        "No data server configured for node {}",
                        node_id
                    ))
                )))?;
        let base_url = if address.starts_with("http://") || address.starts_with("https://") {
            address.clone()
        } else {
            format!("http://{}", address)
        };
        Ok(format!(
            "{}/io/{}",
            base_url.trim_end_matches('/'),
            operation
        ))
    }
}

// Parking requires stable input positions across retries.
const CAN_PARK: bool = cfg!(any(
    feature = "checkpointed-at-least-once",
    feature = "exactly-once"
));

fn retries_in_place(error: &dandelion_commons::DError) -> bool {
    !CAN_PARK
        && matches!(
            error.error,
            DandelionError::Multinode(MultinodeError::NodeUnavailable(_))
        )
}

impl HttpRemoteDataClient {
    fn fetch_remote_data_once(
        &self,
        data: RemoteData,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<(Arc<Context>, Position)>> + Send + '_>> {
        Box::pin(async move {
            trace!(
                "Resolving remote data: node_id={}, data_id={}",
                data.node_id,
                data.data_id
            );
            if data.node_id == self.local_registry.node_id {
                self.local_registry
                    .check_reference(data.incarnation, data.data_id)?;
                return self.local_registry.fetch_context(data.data_id);
            }

            let mut url = self.remote_data_url(data.node_id)?;
            url.push_str(&format!(
                "{}?incarnation={}",
                data.data_id, data.incarnation
            ));
            let durable = is_durable_data_id(data.data_id);
            let unavailable = |reason: String| {
                debug!(
                    "Node {} cannot serve durable data {} yet: {}",
                    data.node_id, data.data_id, reason
                );
                dandelion_err!(DandelionError::Multinode(MultinodeError::NodeUnavailable(
                    format!("node {}: {}", data.node_id, reason)
                )))
            };
            if durable
                && !self
                    .unreachable_nodes
                    .may_try(data.node_id, self.local_registry.is_node_lost(data.node_id))
            {
                return Err(unavailable("not reachable".to_string()));
            }
            let mut response = match self.data_client.get(&url).send().await {
                Ok(response) => {
                    self.unreachable_nodes.reached(data.node_id);
                    response
                }
                Err(err) if durable => {
                    self.unreachable_nodes.unreachable(data.node_id);
                    return Err(unavailable(err.to_string()));
                }
                Err(err) => {
                    return err_dandelion!(DandelionError::Multinode(MultinodeError::DataLost(
                        err.to_string()
                    )));
                }
            };
            if durable && durable_fetch_retryable(response.status()) {
                return Err(unavailable(response.status().to_string()));
            }
            if !response.status().is_success() {
                let lost = !durable || response.status() == reqwest::StatusCode::NOT_FOUND;
                let status = response.status().to_string();
                return err_dandelion!(DandelionError::Multinode(if lost {
                    MultinodeError::DataLost(status)
                } else {
                    MultinodeError::RequestFailed(status)
                }));
            }
            let mut size = 0;
            let mut body = Vec::new();
            loop {
                match response.chunk().await {
                    Ok(Some(frame)) => {
                        size += frame.len();
                        body.push(frame)
                    }
                    Ok(None) => break,
                    Err(err) if durable => {
                        self.unreachable_nodes.unreachable(data.node_id);
                        return Err(unavailable(err.to_string()));
                    }
                    Err(err) => {
                        return err_dandelion!(DandelionError::Multinode(MultinodeError::DataLost(
                            err.to_string()
                        )))
                    }
                }
            }
            trace!("Finished resolving remote data");
            // make sure data is only dropped once we have resolved it
            drop(data);
            Ok((
                Arc::new(Context::new(
                    ContextType::Bytes(Box::new(BytesContext::new(body))),
                    size,
                )),
                Position { offset: 0, size },
            ))
        })
    }

    fn fetch_multiple_data_once<'meta>(
        &'meta self,
        metadata: &'meta mut Vec<(usize, DataItem)>,
        remote_items: Vec<RemoteData>,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<Arc<Context>>> + Send + 'meta>> {
        Box::pin(async move {
            // collect all ids
            let node_id = remote_items[0].node_id;
            let mut body_data = Vec::with_capacity(remote_items.len() * 2 * size_of::<u64>());
            for remote_item in remote_items.iter() {
                body_data.extend(remote_item.incarnation.to_le_bytes());
                body_data.extend(remote_item.data_id.to_le_bytes());
            }

            // for multi item we use the /data/ url without any item id
            let url = self.remote_data_url(node_id)?;
            let durable = remote_items
                .iter()
                .all(|item| is_durable_data_id(item.data_id));
            let unavailable = |reason: String| {
                debug!("Node {} cannot serve durable data yet: {}", node_id, reason);
                dandelion_err!(DandelionError::Multinode(MultinodeError::NodeUnavailable(
                    format!("node {}: {}", node_id, reason)
                )))
            };
            if durable
                && !self
                    .unreachable_nodes
                    .may_try(node_id, self.local_registry.is_node_lost(node_id))
            {
                return Err(unavailable("not reachable".to_string()));
            }
            let mut response = match self.data_client.get(&url).body(body_data).send().await {
                Ok(response) => {
                    self.unreachable_nodes.reached(node_id);
                    response
                }
                Err(err) if durable => {
                    self.unreachable_nodes.unreachable(node_id);
                    return Err(unavailable(err.to_string()));
                }
                Err(err) => {
                    return err_dandelion!(DandelionError::Multinode(MultinodeError::DataLost(
                        err.to_string()
                    )));
                }
            };
            if durable && durable_fetch_retryable(response.status()) {
                return Err(unavailable(response.status().to_string()));
            }
            if !response.status().is_success() {
                let lost = !durable || response.status() == reqwest::StatusCode::NOT_FOUND;
                let status = response.status().to_string();
                return err_dandelion!(DandelionError::Multinode(if lost {
                    MultinodeError::DataLost(status)
                } else {
                    MultinodeError::RequestFailed(status)
                }));
            }

            let mut size = 0;
            let mut body = Vec::new();
            loop {
                match response.chunk().await {
                    Ok(Some(frame)) => {
                        size += frame.len();
                        body.push(frame)
                    }
                    Ok(None) => break,
                    Err(err) if durable => {
                        self.unreachable_nodes.unreachable(node_id);
                        return Err(unavailable(err.to_string()));
                    }
                    Err(err) => {
                        return err_dandelion!(DandelionError::Multinode(MultinodeError::DataLost(
                            err.to_string()
                        )))
                    }
                }
            }
            trace!("Finished resolving remote data");
            // make sure data is only dropped once we have resolved it
            drop(remote_items);

            // assumes the local items sizes are correct
            // also assumes that returned items have the same ordering as they were requested in
            let mut offset = 0;
            for (_, item) in metadata {
                item.data.offset = offset;
                offset += item.data.size;
            }
            // after updating all items, the total offset should be equal to the total amount of data that was received
            assert_eq!(size, offset);

            Ok(Arc::new(Context::new(
                ContextType::Bytes(Box::new(BytesContext::new(body))),
                size,
            )))
        })
    }
}

impl RemoteDataClient for HttpRemoteDataClient {
    fn local_node_id(&self) -> u64 {
        self.local_registry.node_id
    }

    fn resolve_remote_data(
        &self,
        data: RemoteData,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<(Arc<Context>, Position)>> + Send + '_>> {
        Box::pin(async move {
            loop {
                match self.fetch_remote_data_once(data.clone()).await {
                    Err(error) if retries_in_place(&error) => {
                        tokio::time::sleep(DURABLE_FETCH_RETRY_INTERVAL).await
                    }
                    result => return result,
                }
            }
        })
    }

    fn resolve_multiple_data<'meta>(
        &'meta self,
        metadata: &'meta mut Vec<(usize, DataItem)>,
        remote_items: Vec<RemoteData>,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<Arc<Context>>> + Send + 'meta>> {
        Box::pin(async move {
            loop {
                match self
                    .fetch_multiple_data_once(&mut *metadata, remote_items.clone())
                    .await
                {
                    Err(error) if retries_in_place(&error) => {
                        tokio::time::sleep(DURABLE_FETCH_RETRY_INTERVAL).await
                    }
                    result => return result,
                }
            }
        })
    }

    fn delete_remote_data(
        &self,
        data: RemoteData,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<()>> + Send + '_>> {
        trace!(
            "Deleting remote data: node_id={}, data_id={}",
            data.node_id,
            data.data_id
        );
        Box::pin(async move {
            if data.node_id == self.local_registry.node_id {
                if !self
                    .local_registry
                    .is_current_reference(data.incarnation, data.data_id)
                {
                    return Ok(());
                }
                return self.local_registry.delete_exported_data(data.data_id).await;
            }

            let mut url = self.remote_data_url(data.node_id)?;
            url.push_str(&format!(
                "{}?incarnation={}",
                data.data_id, data.incarnation
            ));

            let durable = is_durable_data_id(data.data_id);
            // Cleanup marks exports released once deletion returns.
            let response = loop {
                match self.data_client.delete(&url).send().await {
                    Ok(response) => break response,
                    Err(err) if durable => {
                        debug!(
                            "Waiting for node {} to recover before deleting durable data {}: {}",
                            data.node_id, data.data_id, err
                        );
                        tokio::time::sleep(DURABLE_FETCH_RETRY_INTERVAL).await;
                    }
                    Err(err) => {
                        return err_dandelion!(DandelionError::Multinode(
                            MultinodeError::ConnectionFailed(err.to_string())
                        ));
                    }
                }
            };
            if !response.status().is_success() {
                return err_dandelion!(DandelionError::Multinode(MultinodeError::RequestFailed(
                    response.status().to_string()
                )));
            }
            Ok(())
        })
    }

    #[cfg(feature = "at-least-once")]
    fn durable_data_size(
        &self,
        data: RemoteData,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<Option<usize>>> + Send + '_>> {
        Box::pin(async move {
            if data.node_id == self.local_registry.node_id {
                return Ok(self.local_registry.durable_data_size(data.data_id));
            }
            let mut url = self.remote_data_url(data.node_id)?;
            url.push_str(&data.data_id.to_string());
            let response = self
                .client
                .head(&url)
                .timeout(DURABLE_PROBE_TIMEOUT)
                .send()
                .await
                .map_err(|err| {
                    dandelion_err!(DandelionError::Multinode(MultinodeError::ConnectionFailed(
                        err.to_string()
                    )))
                })?;
            if response.status() == reqwest::StatusCode::NOT_FOUND {
                return Ok(None);
            }
            if !response.status().is_success() {
                return err_dandelion!(DandelionError::Multinode(MultinodeError::RequestFailed(
                    response.status().to_string()
                )));
            }
            response
                .headers()
                .get(DURABLE_SIZE_HEADER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<usize>().ok())
                .map(Some)
                .ok_or_else(|| {
                    dandelion_err!(DandelionError::Multinode(MultinodeError::ProtocolError(
                        "Durable data probe response has no size".to_string()
                    )))
                })
        })
    }

    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    fn publish_io_completion(
        &self,
        completion: IoCoordinationCompletion,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<()>> + Send + '_>> {
        Box::pin(async move {
            let mut recorder = completion.recorder;
            let IoCompletionOutcome::Completed(outputs) = completion.outcome else {
                return Ok(());
            };
            if let Some(recorder) = recorder.as_mut() {
                recorder.record(dandelion_commons::records::RecordPoint::IoOutputExportStart);
            }
            #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
            let committed = self
                .local_registry
                .insert_checkpoint_outputs_async(
                    completion.key.id.run_id,
                    outputs,
                    recorder.clone(),
                )
                .await;
            #[cfg(not(all(
                feature = "checkpointed-at-least-once",
                not(feature = "exactly-once")
            )))]
            let committed = self
                .local_registry
                .insert_durable_outputs_async(completion.key.id.run_id, outputs, recorder.clone())
                .await;
            if let Some(recorder) = recorder.as_mut() {
                recorder.record(dandelion_commons::records::RecordPoint::IoOutputExportEnd);
            }
            let committed = committed?;
            let export_batch_id = committed.batch_id;
            let exported = committed.references;

            let record = completion_record(&completion.key, &exported, completion.claim_id);

            // skip journal entry for local owner
            #[cfg(feature = "checkpointed-at-least-once")]
            if completion.owner_node_id == self.local_registry.node_id {
                if let Some(recorder) = recorder.as_mut() {
                    recorder.record(dandelion_commons::records::RecordPoint::IoOwnerApprovalStart);
                }
                let approval =
                    accept_local_io_completion_record(record.clone(), recorder.clone()).await;
                if let Some(recorder) = recorder.as_mut() {
                    recorder.record(dandelion_commons::records::RecordPoint::IoOwnerApprovalEnd);
                }
                let disposition = match approval {
                    Ok(disposition) => disposition,
                    Err(error) => {
                        for output in &exported {
                            let _ = self
                                .local_registry
                                .delete_durable_exported_data(output.data_id)
                                .await;
                        }
                        self.local_registry
                            .finish_durable_export_batch(export_batch_id);
                        return Err(error);
                    }
                };
                self.local_registry
                    .finish_durable_export_batch(export_batch_id);
                if disposition == IoCompletionDisposition::Delete {
                    for output in exported {
                        self.local_registry
                            .delete_durable_exported_data(output.data_id)
                            .await?;
                    }
                }
                return Ok(());
            }

            let appended = self
                .local_registry
                .append_io_completion_record(&record, recorder.clone())
                .await;
            let appended = match appended {
                Ok(appended) => appended,
                Err(error) => {
                    for output in &exported {
                        let _ = self
                            .local_registry
                            .delete_durable_exported_data(output.data_id)
                            .await;
                    }
                    self.local_registry
                        .finish_durable_export_batch(export_batch_id);
                    return Err(error);
                }
            };
            self.local_registry
                .finish_durable_export_batch(export_batch_id);
            if !appended {
                for output in exported {
                    self.local_registry
                        .delete_durable_exported_data(output.data_id)
                        .await?;
                }
                return Ok(());
            }

            // A standalone owner has no queue connection to deliver through, so accept locally.
            if completion.owner_node_id == self.local_registry.node_id {
                let disposition = accept_delivered_io_completion_record(&record).await?;
                self.local_registry
                    .apply_io_completion_ack(&record.request_id()?, record.claim_id, disposition)
                    .await?;
            }
            Ok(())
        })
    }

    #[cfg(feature = "exactly-once")]
    fn resolve_io(
        &self,
        request: IoResolveRequest,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<IoResolveOutcome>> + Send + '_>> {
        Box::pin(async move {
            let original_data = request
                .original_data
                .as_ref()
                .map(|(data, size)| IoRemoteRef::from_remote(data, *size));
            let response = loop {
                let response = if request.owner_node_id == self.local_registry.node_id {
                    let resolution = self.local_registry.begin_io_resolution_from_node(
                        request.key.clone(),
                        request.set_index,
                        self.local_registry.node_id,
                        self.local_registry.incarnation,
                        original_data.clone(),
                    )?;
                    registry_resolution_response(
                        &self.local_registry,
                        request.key.clone(),
                        resolution,
                        request.set_index,
                    )
                    .await?
                } else {
                    let url = self.io_url(request.owner_node_id, "resolve")?;
                    let body = encode_io_resolve_request(&IoResolveWireRequest {
                        key: request.key.clone(),
                        set_index: request.set_index,
                        requester_node_id: self.local_registry.node_id,
                        requester_incarnation: self.local_registry.incarnation,
                        original_data: original_data.clone(),
                    })
                    .map_err(|error| {
                        dandelion_err!(DandelionError::Multinode(MultinodeError::ProtocolError(
                            error
                        )))
                    })?;
                    let response =
                        self.client
                            .post(url)
                            .body(body)
                            .send()
                            .await
                            .map_err(|error| {
                                dandelion_err!(DandelionError::Multinode(
                                    MultinodeError::RequestFailed(error.to_string())
                                ))
                            })?;
                    if !response.status().is_success() {
                        return err_dandelion!(DandelionError::Multinode(
                            MultinodeError::RequestFailed(response.status().to_string())
                        ));
                    }
                    let bytes = response.bytes().await.map_err(|error| {
                        dandelion_err!(DandelionError::Multinode(MultinodeError::RequestFailed(
                            error.to_string()
                        )))
                    })?;
                    decode_io_resolve_response(&bytes).map_err(|error| {
                        dandelion_err!(DandelionError::Multinode(MultinodeError::RequestFailed(
                            error
                        )))
                    })?
                };
                if response == IoResolveWireResponse::Retry {
                    continue;
                }
                break response;
            };

            Ok(match response {
                IoResolveWireResponse::Execute { input, claim_id } => IoResolveOutcome::Execute {
                    claim_id,
                    input: input.map(|input| match input {
                        IoResolveWireInput::Inline(bytes) => {
                            let size = bytes.len();
                            let context = Arc::new(
                                ReadOnlyContext::from_boxed(bytes.into_boxed_slice()).expect(
                                    "inline I/O resolve bytes should form a read-only context",
                                ),
                            );
                            IoResolveInput::Inline {
                                context,
                                position: Position { offset: 0, size },
                            }
                        }
                        IoResolveWireInput::Remote(data) => {
                            let (data, size) = data.into_remote();
                            IoResolveInput::Remote { data, size }
                        }
                    }),
                },
                IoResolveWireResponse::Completed { data } => {
                    let (data, _) = data.into_remote();
                    IoResolveOutcome::Completed { data }
                }
                IoResolveWireResponse::Failed(error) => IoResolveOutcome::Failed(error),
                IoResolveWireResponse::InputLost(error) => {
                    return err_dandelion!(DandelionError::Multinode(MultinodeError::DataLost(
                        error
                    )))
                }
                IoResolveWireResponse::Unavailable(error) => {
                    return err_dandelion!(DandelionError::Multinode(
                        MultinodeError::NodeUnavailable(error)
                    ))
                }
                IoResolveWireResponse::Retry => unreachable!("retry responses are handled above"),
            })
        })
    }

    #[cfg(feature = "exactly-once")]
    fn publish_io_resolution(
        &self,
        completion: IoCoordinationCompletion,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<()>> + Send + '_>> {
        Box::pin(async move {
            let mut exported_data_ids = Vec::new();
            let mut export_batch_id = None;
            let mut completion_error = None;
            let mut recorder = completion.recorder;
            let mut wire_outcome = match completion.outcome {
                IoCompletionOutcome::Failed(error) => Err(error),
                IoCompletionOutcome::Completed(outputs) => {
                    if let Some(recorder) = recorder.as_mut() {
                        recorder
                            .record(dandelion_commons::records::RecordPoint::IoOutputExportStart);
                    }
                    let exported = self
                        .local_registry
                        .insert_durable_outputs_async(
                            completion.key.id.run_id,
                            outputs,
                            recorder.clone(),
                        )
                        .await;
                    if let Some(recorder) = recorder.as_mut() {
                        recorder.record(dandelion_commons::records::RecordPoint::IoOutputExportEnd);
                    }
                    match exported {
                        Ok(committed) => {
                            export_batch_id = Some(committed.batch_id);
                            exported_data_ids
                                .extend(committed.references.iter().map(|output| output.data_id));
                            Ok(committed.references)
                        }
                        Err(error) => {
                            completion_error = Some(error.clone());
                            Err(error.to_string())
                        }
                    }
                }
            };

            if completion.owner_node_id == self.local_registry.node_id {
                let publish = self
                    .local_registry
                    .commit_local_io_resolution(
                        completion.key,
                        completion.claim_id,
                        wire_outcome,
                        recorder.clone(),
                    )
                    .await;
                if let Some(batch_id) = export_batch_id {
                    self.local_registry.finish_durable_export_batch(batch_id);
                }
                if let Err(error) = publish {
                    for data_id in &exported_data_ids {
                        let _ = self
                            .local_registry
                            .delete_durable_exported_data(*data_id)
                            .await;
                    }
                    return Err(error);
                }
                return match completion_error {
                    Some(error) => Err(error),
                    None => Ok(()),
                };
            }

            // A remote worker journals every successful result until its owner acknowledges it,
            // so delivery can resume after a worker or connection restart.
            let delivery_record = match &wire_outcome {
                Ok(outputs) => {
                    let record = completion_record(&completion.key, outputs, completion.claim_id);
                    match self
                        .local_registry
                        .append_io_completion_record(&record, recorder.clone())
                        .await
                    {
                        Ok(_) => {
                            if let Some(batch_id) = export_batch_id.take() {
                                self.local_registry.finish_durable_export_batch(batch_id);
                            }
                            Some(record)
                        }
                        Err(error) => {
                            for data_id in &exported_data_ids {
                                let _ = self
                                    .local_registry
                                    .delete_durable_exported_data(*data_id)
                                    .await;
                            }
                            wire_outcome = Err(error.to_string());
                            completion_error = Some(error);
                            if let Some(batch_id) = export_batch_id.take() {
                                self.local_registry.finish_durable_export_batch(batch_id);
                            }
                            None
                        }
                    }
                }
                Err(_) => None,
            };

            if let Some(recorder) = recorder.as_mut() {
                recorder.record(dandelion_commons::records::RecordPoint::IoResolvedDeliveryStart);
            }
            let url = self.io_url(completion.owner_node_id, "resolved")?;
            let request = IoResolvedWireRequest {
                key: completion.key,
                claim_id: completion.claim_id,
                outputs: wire_outcome,
            };
            let body = match encode_io_resolved_request(&request) {
                Ok(body) => body,
                Err(error) => {
                    return err_dandelion!(DandelionError::Multinode(
                        MultinodeError::ProtocolError(error)
                    ))
                }
            };
            let rejected = loop {
                match self.client.post(&url).body(body.clone()).send().await {
                    Ok(response) if response.status().is_success() => break false,
                    Ok(response) if response.status() == reqwest::StatusCode::CONFLICT => {
                        break true
                    }
                    Ok(response) => warn!(
                        "Owner rejected coordinated I/O completion with {}, retrying",
                        response.status()
                    ),
                    Err(error) => debug!(
                        "Coordinated I/O completion delivery failed, retrying: {}",
                        error
                    ),
                }
                tokio::time::sleep(DURABLE_FETCH_RETRY_INTERVAL).await;
            };
            if let Some(recorder) = recorder.as_mut() {
                recorder.record(dandelion_commons::records::RecordPoint::IoResolvedDeliveryEnd);
            }
            if rejected {
                warn!("Owner rejected coordinated I/O result, its claim was taken over");
                if let Some(record) = delivery_record {
                    self.local_registry
                        .apply_io_completion_ack(
                            &record.request_id()?,
                            record.claim_id,
                            IoCompletionDisposition::Delete,
                        )
                        .await?;
                }
                return Err(io_claim_lost_error());
            }
            if let Some(record) = delivery_record {
                if let Some(recorder) = recorder.as_mut() {
                    recorder
                        .record(dandelion_commons::records::RecordPoint::IoAcknowledgementStart);
                }
                self.local_registry
                    .acknowledge_io_completion(&record.request_id()?, record.claim_id)
                    .await?;
                if let Some(recorder) = recorder.as_mut() {
                    recorder.record(dandelion_commons::records::RecordPoint::IoAcknowledgementEnd);
                }
            }
            match completion_error {
                Some(error) => Err(error),
                None => Ok(()),
            }
        })
    }

    #[cfg(feature = "exactly-once")]
    fn release_io_claim(
        &self,
        owner_node_id: u64,
        key: IoRequest,
        claim_id: IoClaimId,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<()>> + Send + '_>> {
        Box::pin(async move {
            if owner_node_id == self.local_registry.node_id {
                self.local_registry.release_io_claim(&key, claim_id);
                return Ok(());
            }
            let url = self.io_url(owner_node_id, "release")?;
            let body = encode_io_release_request(&key, claim_id).map_err(|error| {
                dandelion_err!(DandelionError::Multinode(MultinodeError::ProtocolError(
                    error
                )))
            })?;
            loop {
                match self.client.post(&url).body(body.clone()).send().await {
                    Ok(response) if response.status().is_success() => return Ok(()),
                    Ok(response) => warn!(
                        "Owner rejected I/O claim release with {}, retrying",
                        response.status()
                    ),
                    Err(error) => debug!("I/O claim release failed, retrying: {}", error),
                }
                tokio::time::sleep(DURABLE_FETCH_RETRY_INTERVAL).await;
            }
        })
    }

    #[cfg(feature = "exactly-once")]
    fn clear_io_coordination(
        &self,
        run_id: dandelion_commons::RunId,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<()>> + Send + '_>> {
        Box::pin(async move {
            let outputs = self.local_registry.cancel_io_coordination(run_id);
            for output in outputs {
                self.delete_remote_data(output).await?;
            }
            Ok(())
        })
    }
}

#[cfg(feature = "exactly-once")]
async fn read_request_body(mut req: Request<Incoming>) -> Result<Vec<u8>, String> {
    let mut body = Pin::new(req.body_mut());
    let mut bytes = Vec::new();
    while let Some(frame_result) = futures::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await
    {
        let mut frame = frame_result.map_err(|error| error.to_string())?;
        if let Some(data) = frame.data_mut() {
            while data.has_remaining() {
                let chunk = data.chunk();
                bytes.extend_from_slice(chunk);
                let length = chunk.len();
                data.advance(length);
            }
        }
    }
    Ok(bytes)
}

fn not_found(err_string: impl Into<String>) -> Result<Response<ExportedBody>, Infallible> {
    let err_string = err_string.into();
    warn!("Refused remote data request: {}", err_string);
    let mut response = Response::new(ExportedBody::new_error(err_string));
    *response.status_mut() = StatusCode::NOT_FOUND;
    Ok(response)
}

fn request_incarnation(query: Option<&str>) -> Result<u64, String> {
    let Some(query) = query else {
        return Ok(0);
    };
    for pair in query.split('&') {
        if let Some(value) = pair.strip_prefix("incarnation=") {
            return value
                .parse::<u64>()
                .map_err(|err| format!("Invalid incarnation: {}", err));
        }
    }
    Ok(0)
}

fn bad_request(err_string: impl Into<String>) -> Result<Response<ExportedBody>, Infallible> {
    let err_string = err_string.into();
    warn!("Failed to serve remote data request: {}", err_string);
    let mut response = Response::new(ExportedBody::new_error(err_string));
    *response.status_mut() = StatusCode::BAD_REQUEST;
    Ok(response)
}

/// Worker asks: elect a winner or wait for / reuse an existing result.
#[cfg(feature = "exactly-once")]
async fn handle_io_resolve(
    req: Request<Incoming>,
    export_registry: &ExportRegistry,
    permit: OwnedSemaphorePermit,
) -> Result<Response<ExportedBody>, Infallible> {
    let body = match read_request_body(req).await {
        Ok(body) => body,
        Err(error) => return bad_request(error),
    };
    let request = match decode_io_resolve_request(&body) {
        Ok(request) => request,
        Err(error) => return bad_request(format!("Invalid I/O resolve: {}", error)),
    };
    let key = request.key.clone();
    // Registry election: First caller for this key is elected; later callers subscribe as waiters.
    let resolution = match export_registry.begin_io_resolution_from_node(
        request.key,
        request.set_index,
        request.requester_node_id,
        request.requester_incarnation,
        request.original_data,
    ) {
        Ok(resolution) => resolution,
        Err(error) => return bad_request(error.to_string()),
    };
    // A waiter may keep this response open for the duration of the winning I/O, and the winner
    // may receive its original request bytes inline. Neither should retain a bounded data
    // service permit while waiting or copying from the export registry.
    drop(permit);
    // turn registry election into a response to the caller
    let response =
        match registry_resolution_response(export_registry, key, resolution, request.set_index)
            .await
        {
            Ok(response) => response,
            Err(error) => return bad_request(error.to_string()),
        };
    Ok(Response::new(ExportedBody::from_bytes(
        encode_io_resolve_response(&response),
    )))
}

/// Winner publishes the I/O outcome so the owner can persist it and wake waiters.
#[cfg(feature = "exactly-once")]
async fn handle_io_resolved(
    req: Request<Incoming>,
    export_registry: &ExportRegistry,
) -> Result<Response<ExportedBody>, Infallible> {
    let body = match read_request_body(req).await {
        Ok(body) => body,
        Err(error) => return bad_request(error),
    };
    let request = match decode_io_resolved_request(&body) {
        Ok(request) => request,
        Err(error) => return bad_request(format!("Invalid I/O resolved message: {}", error)),
    };
    match export_registry
        .commit_delivered_io_resolution(request.key, request.claim_id, request.outputs)
        .await
    {
        Ok(IoCommitDecision::Commit(_) | IoCommitDecision::AlreadyCommitted) => {
            Ok(Response::new(ExportedBody::from_bytes(Vec::new())))
        }
        Ok(IoCommitDecision::Rejected) => {
            let mut response = Response::new(ExportedBody::new_error(
                "I/O claim was taken over by another worker".to_string(),
            ));
            *response.status_mut() = StatusCode::CONFLICT;
            Ok(response)
        }
        Err(error) => bad_request(format!("Failed to commit I/O completion: {}", error)),
    }
}

#[cfg(feature = "exactly-once")]
async fn handle_io_release(
    req: Request<Incoming>,
    export_registry: &ExportRegistry,
) -> Result<Response<ExportedBody>, Infallible> {
    let body = match read_request_body(req).await {
        Ok(body) => body,
        Err(error) => return bad_request(error),
    };
    match decode_io_release_request(&body) {
        Ok((key, claim_id)) => {
            export_registry.release_io_claim(&key, claim_id);
            Ok(Response::new(ExportedBody::from_bytes(Vec::new())))
        }
        Err(error) => bad_request(format!("Invalid I/O release: {}", error)),
    }
}

// TODO: make data service handler copy free
async fn handle_exported_data(
    req: Request<Incoming>,
    path: &str,
    export_registry: ExportRegistry,
    permit: OwnedSemaphorePermit,
) -> Result<Response<ExportedBody>, Infallible> {
    let Some(id_string) = path.strip_prefix("/data/") else {
        return bad_request(format!("Unknown data server path {}", path));
    };
    let incarnation = match request_incarnation(req.uri().query()) {
        Ok(incarnation) => incarnation,
        Err(err) => return bad_request(err),
    };

    match req.method() {
        &Method::DELETE => match id_string.parse::<u64>() {
            Err(err) => return bad_request(format!("Invalid data id: {}", err)),
            Ok(data_id) => {
                if !export_registry.is_current_reference(incarnation, data_id) {
                    return Ok(Response::new(ExportedBody {
                        inner: VecDeque::new(),
                    }));
                }
                return match export_registry.delete_exported_data(data_id).await {
                    Err(err) => bad_request(format!("Delete failed with: {}", err)),
                    Ok(()) => Ok(Response::new(ExportedBody {
                        inner: VecDeque::new(),
                    })),
                };
            }
        },
        &Method::GET => {
            if !id_string.is_empty() {
                match id_string.parse::<u64>() {
                    Err(err) => return bad_request(format!("Invalid data id: {}", err)),
                    Ok(data_id) => {
                        if let Err(err) = export_registry.check_reference(incarnation, data_id) {
                            return not_found(err.to_string());
                        }
                        return match export_registry.get_exported_data(data_id) {
                            Err(err) => not_found(format!("Get failed with: {}", err)),
                            Ok(data) => Ok(Response::new(ExportedBody::new_single(data))),
                        };
                    }
                }
            }
        }
        // Recovery checks that a checkpoint still exists and has the right size.
        // HEAD answers that without sending the data, unlike GET.
        #[cfg(feature = "at-least-once")]
        &Method::HEAD => {
            return match id_string.parse::<u64>() {
                Err(err) => bad_request(format!("Invalid data id: {}", err)),
                Ok(data_id) => match export_registry.durable_data_size(data_id) {
                    None => not_found(format!("Unknown durable data id {}", data_id)),
                    Some(size) => {
                        let mut response = Response::new(ExportedBody {
                            inner: VecDeque::new(),
                        });
                        response
                            .headers_mut()
                            .insert(DURABLE_SIZE_HEADER, hyper::header::HeaderValue::from(size));
                        Ok(response)
                    }
                },
            }
        }
        method => return bad_request(format!("Unsupported data server method {}", method)),
    }
    // arrive here means we had GET method, but no single item, multiple data ids stored in the body expected
    let mut body = req.into_body();
    let mut body_pin = Pin::new(&mut body);
    let mut ids = Vec::new();
    let mut intermediate = [0u8; 8];
    let mut offset = 0;
    // read all the data ids
    while let Some(frame_result) =
        futures::future::poll_fn(|cx| body_pin.as_mut().poll_frame(cx)).await
    {
        let mut frame = match frame_result.unwrap().into_data() {
            Ok(frame) => frame,
            Err(_) => {
                // if the offset is 0, we can simply ignore trailer frames
                if offset == 0 {
                    break;
                } else {
                    return bad_request(format!(
                        "Got trailer frame, but still need: {}, to complete data id",
                        8 - offset,
                    ));
                }
            }
        };
        if offset > 0 {
            // This assumes that the next frame should contain at least the remainder of the started u64.
            if frame.try_copy_to_slice(&mut intermediate[offset..]).is_ok() {
                ids.push(u64::from_le_bytes(intermediate));
                offset = 0;
            } else {
                return bad_request(format!(
                    "Body did not contain a full array of indices, need: {}, available {}",
                    8 - offset,
                    frame.remaining()
                ));
            }
        }
        while let Ok(data_id) = frame.try_get_u64_le() {
            ids.push(data_id);
        }
        if frame.remaining() > 0 {
            offset = frame.remaining();
            frame.copy_to_slice(&mut intermediate[..offset]);
        }
    }
    if !body_pin.is_end_stream() {
        warn!("Frame poll returned None, but is_end_stream is false");
    }

    if offset > 0 {
        return bad_request(format!(
            "Body did not contain a full array of indices, need: {}, with no more frames",
            8 - offset,
        ));
    }

    drop(permit);

    if ids.len() % 2 != 0 {
        return bad_request("Body did not contain complete (incarnation, data id) pairs");
    }
    let mut data_ids = Vec::with_capacity(ids.len() / 2);
    for reference in ids.chunks_exact(2) {
        if let Err(err) = export_registry.check_reference(reference[0], reference[1]) {
            return not_found(err.to_string());
        }
        data_ids.push(reference[1]);
    }

    match export_registry.get_multiple_data(data_ids) {
        Ok(exports) => Ok(Response::new(ExportedBody { inner: exports })),
        Err(err) => not_found(err.to_string()),
    }
}

async fn service(
    req: Request<Incoming>,
    export_registry: ExportRegistry,
    semaphore: Arc<Semaphore>,
) -> Result<Response<ExportedBody>, Infallible> {
    let permit = semaphore.acquire_owned().await.unwrap();
    let path = req.uri().path().to_string();
    match path.as_str() {
        #[cfg(feature = "exactly-once")]
        "/io/resolve" if req.method() == Method::POST => {
            handle_io_resolve(req, &export_registry, permit).await
        }
        #[cfg(feature = "exactly-once")]
        "/io/resolved" if req.method() == Method::POST => {
            handle_io_resolved(req, &export_registry).await
        }
        #[cfg(feature = "exactly-once")]
        "/io/release" if req.method() == Method::POST => {
            handle_io_release(req, &export_registry).await
        }
        path => handle_exported_data(req, path, export_registry, permit).await,
    }
}

pub static CONCURRENCY_LIMIT: OnceLock<usize> = OnceLock::new();

pub async fn service_loop(port: u16, export_registry: ExportRegistry) {
    let addr: SocketAddr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = TcpListener::bind(addr).await.unwrap();
    debug!("Data server ready");

    let mut sigterm_stream = tokio::signal::unix::signal(SignalKind::terminate()).unwrap();
    let mut sigint_stream = tokio::signal::unix::signal(SignalKind::interrupt()).unwrap();
    let mut sigquit_stream = tokio::signal::unix::signal(SignalKind::quit()).unwrap();

    let concurrency_limit = CONCURRENCY_LIMIT
        .get()
        .expect("Should always be initialized by server main in normal operation");
    let semaphore = Arc::new(Semaphore::new(*concurrency_limit));

    loop {
        tokio::select! {
            connection_pair = listener.accept() => {
                let semaphore_clone = semaphore.clone();
                let (stream, _) = connection_pair.unwrap();
                let io = hyper_util::rt::TokioIo::new(stream);
                let service_registry = export_registry.clone();
                tokio::task::spawn(async move {
                    if let Err(err) = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new())
                        .serve_connection_with_upgrades(
                            io,
                            service_fn(|req| service(req, service_registry.clone(), semaphore_clone.clone())),
                        )
                        .await
                    {
                        error!("Data request serving failed with error: {:?}", err);
                    }
                });
            }
            _ = sigterm_stream.recv() => return,
            _ = sigint_stream.recv() => return,
            _ = sigquit_stream.recv() => return,
        }
    }
}

#[cfg(all(
    test,
    any(feature = "checkpointed-at-least-once", feature = "exactly-once")
))]
mod checkpoint_tests {
    use super::*;
    use dandelion_commons::RunId;

    async fn insert_test_export(registry: &ExportRegistry, value: u8) -> RemoteData {
        let bytes = vec![value];
        let item = DataItem {
            ident: "item".to_string(),
            key: value.into(),
            data: Position {
                offset: 0,
                size: bytes.len(),
            },
        };
        registry
            .insert_durable_function(
                &item,
                Arc::new(ReadOnlyContext::from_boxed(bytes.into_boxed_slice()).unwrap()),
            )
            .await
            .unwrap()
    }

    pub(super) fn completed_test_output(value: u8) -> IoCompletedOutput {
        let bytes = vec![value];
        IoCompletedOutput {
            item: DataItem {
                ident: "item".to_string(),
                key: value.into(),
                data: Position {
                    offset: 0,
                    size: bytes.len(),
                },
            },
            context: Arc::new(ReadOnlyContext::from_boxed(bytes.into_boxed_slice()).unwrap()),
        }
    }

    async fn persisted_data_id_high_watermark(root: &Path, node_id: u64) -> u64 {
        fs::read_to_string(
            root.join(node_id.to_string())
                .join(NEXT_DURABLE_DATA_ID_FILE),
        )
        .await
        .unwrap()
        .trim()
        .parse()
        .unwrap()
    }

    async fn pending_completion(registry: &ExportRegistry) -> (IoRequestId, u64) {
        let bytes = b"checkpoint".to_vec();
        let item = DataItem {
            ident: "item".to_string(),
            key: 7,
            data: Position {
                offset: 0,
                size: bytes.len(),
            },
        };
        let remote = registry
            .insert_durable_function(
                &item,
                Arc::new(ReadOnlyContext::from_boxed(bytes.into_boxed_slice()).unwrap()),
            )
            .await
            .unwrap();
        let record = IoCompletionRecord {
            id: machine_interface::composition::IoRequestId {
                run_id: RunId::now_v7(),
                io_path: vec![3].into(),
                request_item_index: 0,
            },
            function: machine_interface::function_driver::functions::SystemFunction::HTTP,
            claim_id: None,
            outputs: vec![IoCompletionOutputSet {
                set_index: 0,
                set_name: "headers".to_string(),
                items: vec![IoCompletionItem {
                    identifier: item.ident,
                    key: item.key.into(),
                    location: IoCompletionData::Remote {
                        node_id: remote.node_id,
                        data_id: remote.data_id,
                        size: item.data.size,
                    },
                }],
            }],
        };
        let key = record.request_id().unwrap();
        registry
            .append_io_completion_record(&record, None)
            .await
            .unwrap();
        (key, remote.data_id)
    }

    pub(super) async fn registry_for_test(name: &str) -> (PathBuf, ExportRegistry) {
        let root = std::env::temp_dir().join(format!("dandelion-{name}-{}", RunId::now_v7()));
        let registry = ExportRegistry::with_durable_storage(7, &root)
            .await
            .unwrap();
        (root, registry)
    }

    #[tokio::test]
    async fn journal_loading_handles_damaged_records_according_to_guarantee() {
        let (root, registry) = registry_for_test("damaged-journal").await;
        let (key, _) = pending_completion(&registry).await;
        let record = registry.pending_io_completion_records().pop().unwrap();
        let valid = format_io_completion_line(&record).unwrap();
        let path = root.join("7").join(IO_COMPLETION_JOURNAL_FILE);
        // Cover malformed text, invalid UTF-8, an unknown event, and a valid
        // record without its final newline. Valid records after damage survive.
        for damaged in [
            b"not a record\n".to_vec(),
            vec![0xff, b'\n'],
            b"event=unknown\n".to_vec(),
            valid.replace("function=HTTP", "function=unknown").into_bytes(),
        ] {
            let mut bytes = valid.as_bytes().to_vec();
            bytes.extend_from_slice(&damaged);
            bytes.extend_from_slice(valid.as_bytes());
            bytes.extend_from_slice(valid.trim_end_matches('\n').as_bytes());
            fs::write(&path, bytes).await.unwrap();
            let loaded = load_io_completion_journal(path.parent().unwrap()).await;
            if cfg!(all(
                feature = "checkpointed-at-least-once",
                not(feature = "exactly-once")
            )) {
                let loaded = loaded.unwrap();
                assert_eq!(loaded.len(), 2);
                assert!(loaded
                    .iter()
                    .all(|entry| entry.record.request_id().unwrap() == key));
                // Startup uses the same tolerant loader.
                let restored = ExportRegistry::with_durable_storage(7, &root)
                    .await
                    .unwrap();
                assert_eq!(restored.pending_io_completion_records().len(), 2);
            } else {
                assert!(loaded.is_err());
            }
        }
        fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn journal_loading_accepts_missing_empty_and_valid_journals() {
        let (root, registry) = registry_for_test("valid-journal").await;
        let directory = root.join("7");
        assert!(load_io_completion_journal(&directory)
            .await
            .unwrap()
            .is_empty());
        let path = directory.join(IO_COMPLETION_JOURNAL_FILE);
        fs::write(&path, []).await.unwrap();
        assert!(load_io_completion_journal(&directory)
            .await
            .unwrap()
            .is_empty());
        let (key, _) = pending_completion(&registry).await;
        let records = load_io_completion_journal(&directory).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].record.request_id().unwrap(), key);
        fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn delete_ack_removes_losing_output_and_journal_entry() {
        let (root, registry) = registry_for_test("alo-delete-ack").await;
        let (key, data_id) = pending_completion(&registry).await;
        assert!(registry
            .apply_io_completion_ack(&key, None, IoCompletionDisposition::Delete)
            .await
            .unwrap());
        assert!(registry.pending_io_completion_records().is_empty());
        assert!(registry.fetch_context(data_id).is_err());
        fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn restart_finishes_discarded_cleanup_without_replaying_the_losing_claim() {
        let (root, registry) = registry_for_test("discarded-claim-cleanup").await;
        let (key, losing_data) = pending_completion(&registry).await;
        let mut winner = registry.pending_io_completion_records().pop().unwrap();
        let winning_claim = IoClaimId {
            owner_incarnation: 2,
            sequence: 1,
        };
        let winning_data = insert_test_export(&registry, 2).await.data_id;
        winner.claim_id = Some(winning_claim);
        winner.outputs[0].items[0].location = IoCompletionData::Remote {
            node_id: registry.node_id,
            data_id: winning_data,
            size: 1,
        };
        assert!(registry
            .append_io_completion_record(&winner, None)
            .await
            .unwrap());

        // Interrupt cleanup after journaling the discard decision but before removing the file.
        let directory = root.join(registry.node_id.to_string());
        let path = durable_data_path(&directory, losing_data);
        let bytes = fs::read(&path).await.unwrap();
        fs::remove_file(&path).await.unwrap();
        fs::create_dir(&path).await.unwrap();
        assert!(registry
            .apply_io_completion_ack(&key, None, IoCompletionDisposition::Delete)
            .await
            .is_err());
        let journal = load_io_completion_journal(&directory).await.unwrap();
        assert!(journal[0].discarded);
        assert_eq!(registry.pending_io_completion_records().len(), 1);
        fs::remove_dir(&path).await.unwrap();
        fs::write(&path, bytes).await.unwrap();
        let node_id = registry.node_id;
        drop(registry);

        let restored = ExportRegistry::with_durable_storage(node_id, &root)
            .await
            .unwrap();
        assert!(!fs::try_exists(&path).await.unwrap());
        assert!(restored.fetch_context(winning_data).is_ok());
        let journal = load_io_completion_journal(&directory).await.unwrap();
        assert_eq!(journal.len(), 1);
        assert_eq!(journal[0].record.claim_id, Some(winning_claim));
        assert!(!journal[0].discarded);
        fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn restart_removes_interrupted_atomic_writes() {
        let (root, registry) = registry_for_test("interrupted-writes").await;
        let node_id = registry.node_id;
        let directory = root.join(node_id.to_string());
        let leftovers = [
            directory.join(format!("{}.data.tmp", DURABLE_DATA_ID_START + 100)),
            directory.join(format!("{IO_COMPLETION_JOURNAL_FILE}.tmp")),
        ];
        for path in &leftovers {
            fs::write(path, b"partial").await.unwrap();
        }
        drop(registry);

        ExportRegistry::with_durable_storage(node_id, &root)
            .await
            .unwrap();
        for path in &leftovers {
            assert!(!fs::try_exists(path).await.unwrap());
        }
        fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn retain_ack_keeps_winner_output() {
        let (root, registry) = registry_for_test("alo-retain-ack").await;
        let (key, data_id) = pending_completion(&registry).await;
        assert!(registry
            .apply_io_completion_ack(&key, None, IoCompletionDisposition::Retain)
            .await
            .unwrap());
        assert!(registry.pending_io_completion_records().is_empty());
        assert!(registry.fetch_context(data_id).is_ok());
        fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn durable_ids_are_allocated_without_rewriting_reserved_high_watermark() {
        let (root, registry) = registry_for_test("durable-id-reservation").await;
        let high_watermark = persisted_data_id_high_watermark(&root, 7).await;

        let first = insert_test_export(&registry, 1).await;
        let second = insert_test_export(&registry, 2).await;

        assert_eq!(second.data_id, first.data_id + 1);
        assert_eq!(
            persisted_data_id_high_watermark(&root, 7).await,
            high_watermark
        );
        fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn restart_does_not_reuse_deleted_or_unused_reserved_ids() {
        let (root, registry) = registry_for_test("durable-id-restart").await;
        let first = insert_test_export(&registry, 1).await;
        let first_high_watermark = persisted_data_id_high_watermark(&root, 7).await;
        registry
            .delete_durable_exported_data(first.data_id)
            .await
            .unwrap();
        drop(registry);

        let restored = ExportRegistry::with_durable_storage(7, &root)
            .await
            .unwrap();
        let after_restart = insert_test_export(&restored, 2).await;

        assert_eq!(after_restart.data_id, first_high_watermark);
        assert!(after_restart.data_id > first.data_id);
        fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn failed_reservation_does_not_publish_batch_ids() {
        let (root, registry) = registry_for_test("durable-id-reservation-failure").await;
        let (directory, boundary) = {
            let mut inner = registry.inner.lock().unwrap();
            let store = inner.durable_store.as_mut().unwrap();
            store.next_data_id = store.reserved_until;
            (store.directory.clone(), store.reserved_until)
        };
        // Force the atomic reservation replacement to fail.
        let path = directory.join(NEXT_DURABLE_DATA_ID_FILE);
        fs::remove_file(&path).await.unwrap();
        fs::create_dir(&path).await.unwrap();
        assert!(registry
            .reserve_durable_export_batch(RunId::now_v7(), 2)
            .await
            .is_err());
        {
            let inner = registry.inner.lock().unwrap();
            let store = inner.durable_store.as_ref().unwrap();
            assert_eq!(store.next_data_id, boundary);
            assert_eq!(store.reserved_until, boundary);
            assert!(inner.pending_durable_exports.is_empty());
        }
        fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn exhausting_a_reserved_block_persists_the_next_block_before_allocation() {
        let (root, registry) = registry_for_test("durable-id-boundary").await;
        let first_high_watermark = persisted_data_id_high_watermark(&root, 7).await;
        {
            let mut inner = registry.inner.lock().unwrap();
            let store = inner.durable_store.as_mut().unwrap();
            store.next_data_id = store.reserved_until;
        }

        let first_in_next_block = insert_test_export(&registry, 1).await;
        let second_high_watermark = persisted_data_id_high_watermark(&root, 7).await;

        assert_eq!(first_in_next_block.data_id, first_high_watermark);
        assert_eq!(
            second_high_watermark,
            first_high_watermark + DURABLE_DATA_ID_BLOCK_SIZE
        );
        fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn persisted_batch_is_invisible_until_all_outputs_are_committed() {
        let (root, registry) = registry_for_test("durable-batch-visibility").await;
        let run_id = RunId::now_v7();
        let (batch_id, directory, data_ids) = registry
            .reserve_durable_export_batch(run_id, 2)
            .await
            .unwrap();
        let outputs = data_ids
            .iter()
            .enumerate()
            .map(|(index, data_id)| PreparedDurableOutput {
                data_id: *data_id,
                size: 1,
                bytes: vec![index as u8],
            })
            .collect::<Vec<_>>();
        let outputs = write_durable_export_batch(&directory, outputs)
            .await
            .unwrap();

        assert!(data_ids
            .iter()
            .all(|data_id| registry.fetch_context(*data_id).is_err()));
        let committed = registry
            .commit_durable_export_batch(batch_id, outputs)
            .unwrap();

        assert!(committed
            .references
            .iter()
            .all(|reference| registry.fetch_context(reference.data_id).is_ok()));
        registry.finish_durable_export_batch(committed.batch_id);
        fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_batches_receive_distinct_durable_outputs() {
        let (root, registry) = registry_for_test("durable-batch-concurrency").await;
        let first_registry = registry.clone();
        let second_registry = registry.clone();
        let (first, second) = tokio::join!(
            first_registry.insert_durable_outputs_async(
                RunId::now_v7(),
                vec![completed_test_output(1), completed_test_output(2)],
                None,
            ),
            second_registry.insert_durable_outputs_async(
                RunId::now_v7(),
                vec![completed_test_output(3), completed_test_output(4)],
                None,
            )
        );
        let first = first.unwrap();
        let second = second.unwrap();

        let mut all_ids = first
            .references
            .iter()
            .map(|reference| reference.data_id)
            .chain(second.references.iter().map(|reference| reference.data_id))
            .collect::<Vec<_>>();
        all_ids.sort_unstable();
        all_ids.dedup();
        assert_eq!(all_ids.len(), 4);
        assert!(first
            .references
            .iter()
            .chain(&second.references)
            .all(|reference| registry.fetch_context(reference.data_id).is_ok()));
        registry.finish_durable_export_batch(first.batch_id);
        registry.finish_durable_export_batch(second.batch_id);
        fs::remove_dir_all(root).await.unwrap();
    }
}

#[cfg(test)]
mod test_server {
    use super::*;

    pub(crate) async fn spawn_test_data_server(
        export_registry: ExportRegistry,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let semaphore = Arc::new(Semaphore::new(16));
        let handle = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let io = hyper_util::rt::TokioIo::new(stream);
                let service_registry = export_registry.clone();
                let service_semaphore = semaphore.clone();
                tokio::spawn(async move {
                    hyper_util::server::conn::auto::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection_with_upgrades(
                        io,
                        service_fn(move |request| {
                            service(request, service_registry.clone(), service_semaphore.clone())
                        }),
                    )
                    .await
                    .unwrap();
                });
            }
        });
        (format!("http://{}", address), handle)
    }
}

#[cfg(test)]
mod incarnation_tests {
    use super::test_server::spawn_test_data_server;
    use super::*;

    #[cfg(feature = "at-least-once")]
    #[test]
    fn late_disconnect_does_not_mark_a_reconnected_node_lost() {
        let registry = ExportRegistry::new(1);
        let (old, _) = registry.node_connected(2, 1);
        let (new, previous) = registry.node_connected(2, 1);
        assert_eq!(previous, None);
        registry.node_lost(2, old);
        assert!(!registry.is_node_lost(2));
        registry.node_lost(2, new);
        assert!(registry.is_node_lost(2));
        registry.node_connected(2, 2);
        assert!(!registry.is_node_lost(2));
    }

    fn insert_bytes(registry: &ExportRegistry, bytes: &[u8]) -> RemoteData {
        let item = DataItem {
            ident: "item".to_string(),
            key: 0,
            data: Position {
                offset: 0,
                size: bytes.len(),
            },
        };
        let context = Arc::new(Context::new(
            ContextType::Bytes(Box::new(BytesContext::new(vec![
                bytes::Bytes::copy_from_slice(bytes),
            ]))),
            bytes.len(),
        ));
        registry.insert_function(&item, context, None)
    }

    fn assert_data_lost<T>(result: DandelionResult<T>) {
        match result {
            Err(err) => assert!(
                matches!(
                    err.error,
                    DandelionError::Multinode(MultinodeError::DataLost(_))
                ),
                "expected DataLost, got {}",
                err
            ),
            Ok(_) => panic!("stale reference should not resolve"),
        }
    }

    #[tokio::test]
    async fn durable_fetch_reports_unavailable_node_and_fails_on_bad_requests() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for response in [
                "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                "HTTP/1.1 200 OK\r\ncontent-length: 3\r\nconnection: close\r\n\r\nabc",
                "HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                let _ = socket.read(&mut request).await.unwrap();
                socket.write_all(response.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });
        let remote_client = HttpRemoteDataClient::new(
            BTreeMap::from([(2, address.to_string())]),
            ExportRegistry::new(1),
        );
        let data = RemoteData::durable(2, DURABLE_DATA_ID_START);

        let error = remote_client
            .fetch_remote_data_once(data.clone())
            .await
            .unwrap_err();
        assert!(matches!(
            error.error,
            DandelionError::Multinode(MultinodeError::NodeUnavailable(_))
        ));

        let (context, position) = remote_client
            .fetch_remote_data_once(data.clone())
            .await
            .unwrap();
        let mut bytes = vec![0; position.size];
        context.read(position.offset, &mut bytes).unwrap();
        assert_eq!(b"abc".to_vec(), bytes);

        let error = remote_client
            .fetch_remote_data_once(data)
            .await
            .unwrap_err();
        assert!(matches!(
            error.error,
            DandelionError::Multinode(MultinodeError::RequestFailed(_))
        ));
        server.await.unwrap();
    }

    #[test]
    fn lost_node_gets_one_probe_and_other_fetches_fail_fast() {
        let nodes = UnreachableNodes::default();
        assert!(nodes.may_try(2, true));
        assert!(!nodes.may_try(2, true));
        assert!(!nodes.may_try(2, false));
        assert!(nodes.may_try(3, false));
        nodes.reached(2);
        assert!(nodes.may_try(2, false));
    }

    #[tokio::test]
    async fn durable_fetch_parks_or_waits_on_temporary_errors_only() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for response in [
                "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                "HTTP/1.1 200 OK\r\ncontent-length: 3\r\nconnection: close\r\n\r\nabc",
                "HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                let _ = socket.read(&mut request).await.unwrap();
                socket.write_all(response.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });
        let remote_client = HttpRemoteDataClient::new(
            BTreeMap::from([(2, address.to_string())]),
            ExportRegistry::new(1),
        );
        let data = RemoteData::durable(2, DURABLE_DATA_ID_START);

        if CAN_PARK {
            let error = remote_client
                .resolve_remote_data(data.clone())
                .await
                .unwrap_err();
            assert!(matches!(
                error.error,
                DandelionError::Multinode(MultinodeError::NodeUnavailable(_))
            ));
        }
        let (_, position) = remote_client
            .resolve_remote_data(data.clone())
            .await
            .unwrap();
        assert_eq!(3, position.size);

        let error = remote_client.resolve_remote_data(data).await.unwrap_err();
        assert!(matches!(
            error.error,
            DandelionError::Multinode(MultinodeError::RequestFailed(_))
        ));
        server.await.unwrap();
    }

    #[cfg(feature = "at-least-once")]
    #[tokio::test]
    async fn durable_delete_waits_for_a_down_node() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let remote_client = Arc::new(HttpRemoteDataClient::new(
            BTreeMap::from([(2, address.to_string())]),
            ExportRegistry::new(1),
        ));

        let delete = {
            let remote_client = remote_client.clone();
            tokio::spawn(async move {
                remote_client
                    .delete_remote_data(RemoteData::durable(2, DURABLE_DATA_ID_START))
                    .await
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert!(!delete.is_finished());

        let listener = TcpListener::bind(address).await.unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let _ = socket.read(&mut request).await.unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), delete)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn durable_fetch_fails_fast_while_a_node_is_unreachable() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let remote_client = HttpRemoteDataClient::new(
            BTreeMap::from([(2, address.to_string())]),
            ExportRegistry::new(1),
        );
        let data = RemoteData::durable(2, DURABLE_DATA_ID_START);
        remote_client.unreachable_nodes.unreachable(2);

        let error = remote_client
            .fetch_remote_data_once(data.clone())
            .await
            .unwrap_err();
        assert!(matches!(
            error.error,
            DandelionError::Multinode(MultinodeError::NodeUnavailable(_))
        ));

        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                let _ = socket.read(&mut request).await.unwrap();
                socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\ncontent-length: 3\r\nconnection: close\r\n\r\nabc",
                    )
                    .await
                    .unwrap();
                socket.shutdown().await.unwrap();
            }
        });
        tokio::time::sleep(UNREACHABLE_PROBE_INTERVAL).await;
        for _ in 0..2 {
            let (_, position) = remote_client
                .fetch_remote_data_once(data.clone())
                .await
                .unwrap();
            assert_eq!(3, position.size);
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn restarted_node_refuses_references_from_its_previous_incarnation() {
        let node_id = 2;
        let crashed = ExportRegistry::new(node_id);
        let stale = insert_bytes(&crashed, b"old");
        drop(crashed);
        let restarted = ExportRegistry::new(node_id);
        let current = insert_bytes(&restarted, b"new");
        assert_eq!(stale.data_id, current.data_id);
        assert_ne!(stale.incarnation, current.incarnation);

        let (url, server) = spawn_test_data_server(restarted.clone()).await;
        let remote_client =
            HttpRemoteDataClient::new(BTreeMap::from([(node_id, url)]), ExportRegistry::new(1));
        assert_data_lost(remote_client.resolve_remote_data(stale.clone()).await);
        let (context, position) = remote_client
            .resolve_remote_data(current.clone())
            .await
            .unwrap();
        let mut bytes = vec![0; position.size];
        context.read(position.offset, &mut bytes).unwrap();
        assert_eq!(b"new".to_vec(), bytes);

        let item = |size| {
            (
                0,
                DataItem {
                    ident: "item".to_string(),
                    key: 0,
                    data: Position { offset: 0, size },
                },
            )
        };
        let mut metadata = vec![item(3), item(3)];
        assert_data_lost(
            remote_client
                .resolve_multiple_data(&mut metadata, vec![current.clone(), stale.clone()])
                .await,
        );

        remote_client
            .delete_remote_data(stale.clone())
            .await
            .unwrap();
        assert!(restarted.fetch_context(current.data_id).is_ok());

        let local_client = HttpRemoteDataClient::new(BTreeMap::new(), restarted.clone());
        assert_data_lost(local_client.resolve_remote_data(stale.clone()).await);
        local_client.delete_remote_data(stale).await.unwrap();
        assert!(restarted.fetch_context(current.data_id).is_ok());
        server.abort();
    }

    #[test]
    fn durable_references_ignore_incarnation() {
        let registry = ExportRegistry::new(1);
        assert!(registry.is_current_reference(0, DURABLE_DATA_ID_START));
        assert!(registry.is_current_reference(registry.get_incarnation(), 0));
        assert!(!registry.is_current_reference(0, 0));
    }
}

#[cfg(all(test, feature = "exactly-once"))]
mod tests {
    use super::checkpoint_tests::{completed_test_output, registry_for_test};
    use super::test_server::spawn_test_data_server;
    use super::*;
    #[cfg(feature = "timestamp")]
    use dandelion_commons::records::{RecordPoint, Recorder};
    use dandelion_commons::RunId;
    use machine_interface::composition::IoCompletedOutput;
    use machine_interface::memory_domain::{read_only::ReadOnlyContext, ContextTrait};
    use std::{path::PathBuf, sync::OnceLock, time::Duration};

    fn configure_test_recovery_log() {
        static TEST_RECOVERY_ROOT: OnceLock<PathBuf> = OnceLock::new();
        let root = TEST_RECOVERY_ROOT.get_or_init(|| {
            std::env::temp_dir().join(format!(
                "dandelion-multinode-recovery-tests-{}",
                std::process::id()
            ))
        });
        machine_interface::function_driver::system_driver::recovery_log::set_recovery_log_root(
            root.clone(),
        )
        .unwrap();
    }

    fn context_bytes(context: &Context, position: Position) -> Vec<u8> {
        let mut bytes = vec![0; position.size];
        context.read(position.offset, &mut bytes).unwrap();
        bytes
    }

    #[test]
    fn duplicate_names_and_keys_elect_separate_positional_requests() {
        let registry = ExportRegistry::new(1);
        let base = coordination_key();
        for (call, request_item_index) in [(17, 0), (17, 1), (18, 0)] {
            let mut key = base.clone();
            key.id.io_path = vec![call].into();
            key.id.request_item_index = request_item_index;
            let encoded = proto_coordination_key(&key).unwrap();
            let decoded = coordination_key_from_proto(encoded).unwrap();
            assert_eq!(decoded.id.io_path, key.id.io_path);
            assert_eq!(decoded.id.request_item_index, request_item_index);
            assert!(matches!(
                registry
                    .begin_io_resolution(decoded.clone(), 0, None)
                    .unwrap(),
                RegistryIoResolution::Execute(_, _)
            ));
            assert!(matches!(
                registry.begin_io_resolution(decoded, 1, None).unwrap(),
                RegistryIoResolution::Wait(_)
            ));
        }
    }

    fn coordination_key() -> IoRequest {
        let run_id = RunId::now_v7();
        machine_interface::function_driver::system_driver::recovery_log::activate_async_run_logging(
            run_id,
        );
        IoRequest {
            id: machine_interface::composition::IoRequestId {
                run_id,
                io_path: vec![17].into(),
                request_item_index: 0,
            },
            function: machine_interface::function_driver::functions::SystemFunction::HTTP,
            identifier: "request".to_string(),
            item_key: 3,
        }
    }

    #[cfg(feature = "exactly-once")]
    #[tokio::test]
    async fn restarted_holder_connecting_first_wakes_claim_waiters() {
        let registry = ExportRegistry::new(1);
        let key = coordination_key();
        registry.node_connected(2, 1);
        registry.node_connected(3, 1);
        assert!(matches!(
            registry
                .begin_io_resolution_from_node(key.clone(), 0, 2, 1, None)
                .unwrap(),
            RegistryIoResolution::Execute(None, _)
        ));
        let resolution = registry
            .begin_io_resolution_from_node(key.clone(), 0, 3, 1, None)
            .unwrap();
        assert!(matches!(resolution, RegistryIoResolution::Wait(_)));
        let waiter = {
            let registry = registry.clone();
            let key = key.clone();
            tokio::spawn(async move {
                registry_resolution_response(&registry, key, resolution, 0).await
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!waiter.is_finished());

        registry.node_connected(2, 2);
        let response = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(response, IoResolveWireResponse::Unavailable(_)));
    }

    async fn submitted_coordination_key() -> IoRequest {
        let key = coordination_key();
        machine_interface::function_driver::system_driver::recovery_log::append_submission_line(
            key.id.run_id,
            &format!(
                "event=invocation_submitted run_id={} request_len=0 request_b64= is_cold=false\n",
                key.id.run_id
            ),
        )
        .await
        .unwrap();
        key
    }

    #[tokio::test]
    async fn http_io_resolution_waits_publishes_and_fetches_winner_output() {
        configure_test_recovery_log();
        let owner_node_id = 1;
        let winner_node_id = 2;
        let duplicate_node_id = 3;
        let test_root = std::env::temp_dir().join(format!(
            "dandelion-coordinated-http-test-{}",
            RunId::now_v7()
        ));
        let owner_registry = ExportRegistry::new(owner_node_id);
        let winner_registry = ExportRegistry::with_durable_storage(winner_node_id, &test_root)
            .await
            .unwrap();
        let duplicate_registry = ExportRegistry::new(duplicate_node_id);

        let original_bytes = b"owner-local HTTP request".to_vec();
        let original_item = DataItem {
            ident: "request".to_string(),
            key: 3,
            data: Position {
                offset: 0,
                size: original_bytes.len(),
            },
        };
        let original_context = Arc::new(
            ReadOnlyContext::from_boxed(original_bytes.clone().into_boxed_slice()).unwrap(),
        );
        let original_data = owner_registry.insert_function(&original_item, original_context, None);

        let (owner_url, owner_server) = spawn_test_data_server(owner_registry.clone()).await;
        let (winner_url, winner_server) = spawn_test_data_server(winner_registry.clone()).await;
        let node_map = BTreeMap::from([(owner_node_id, owner_url), (winner_node_id, winner_url)]);
        let winner_client = Arc::new(HttpRemoteDataClient::new(node_map.clone(), winner_registry));
        let duplicate_client = Arc::new(HttpRemoteDataClient::new(node_map, duplicate_registry));
        let key = submitted_coordination_key().await;
        let resolve_request = IoResolveRequest {
            owner_node_id,
            key: key.clone(),
            set_index: 0,
            original_data: Some((original_data, original_bytes.len())),
        };

        let winner_resolution = winner_client
            .resolve_io(resolve_request.clone())
            .await
            .unwrap();
        let (input_context, input_position, claim_id) = match winner_resolution {
            IoResolveOutcome::Execute {
                input: Some(IoResolveInput::Inline { context, position }),
                claim_id,
            } => (context, position, claim_id),
            _ => panic!("first worker should execute with owner-local input bytes"),
        };
        assert_eq!(
            original_bytes,
            context_bytes(input_context.as_ref(), input_position)
        );

        let duplicate_client_clone = duplicate_client.clone();
        let duplicate_resolution =
            tokio::spawn(async move { duplicate_client_clone.resolve_io(resolve_request).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let waiter_registered = {
                    let inner = owner_registry.inner.lock().unwrap();
                    matches!(
                        inner.io_resolutions.get(&key.id),
                        Some(IoResolutionState::Running { result, .. })
                            if result.receiver_count() > 0
                    )
                };
                if waiter_registered {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("duplicate HTTP resolve should register as a waiter");
        assert!(
            !duplicate_resolution.is_finished(),
            "duplicate resolve should remain blocked until the winner publishes"
        );

        let output_bytes = b"HTTP operation result from first worker".to_vec();
        let output_item = DataItem {
            ident: "response".to_string(),
            key: 3,
            data: Position {
                offset: 0,
                size: output_bytes.len(),
            },
        };
        let output_context =
            Arc::new(ReadOnlyContext::from_boxed(output_bytes.clone().into_boxed_slice()).unwrap());
        winner_client
            .publish_io_resolution(IoCoordinationCompletion {
                owner_node_id,
                key,
                outcome: IoCompletionOutcome::Completed(vec![IoCompletedOutput {
                    item: output_item,
                    context: output_context,
                }]),
                recorder: None,
                claim_id: Some(claim_id),
            })
            .await
            .unwrap();

        let resolved_data = match tokio::time::timeout(Duration::from_secs(2), duplicate_resolution)
            .await
            .expect("duplicate resolve should wake after publication")
            .unwrap()
            .unwrap()
        {
            IoResolveOutcome::Completed { data } => data,
            _ => panic!("duplicate worker should receive the completed remote reference"),
        };
        assert_eq!(winner_node_id, resolved_data.node_id);
        let (resolved_context, resolved_position) = duplicate_client
            .resolve_remote_data(resolved_data)
            .await
            .unwrap();
        assert_eq!(
            output_bytes,
            context_bytes(resolved_context.as_ref(), resolved_position)
        );

        owner_server.abort();
        winner_server.abort();
        fs::remove_dir_all(test_root).await.unwrap();
    }

    #[tokio::test]
    async fn first_io_resolve_wins_and_waiter_receives_requested_output() {
        let registry = ExportRegistry::new(1);
        let key = coordination_key();
        let original = IoRemoteRef {
            node_id: 9,
            incarnation: 0,
            data_id: 4,
            size: 21,
        };
        let claim_id = match registry
            .begin_io_resolution(key.clone(), 0, Some(original.clone()))
            .unwrap()
        {
            RegistryIoResolution::Execute(Some(data), claim_id) if data == original => claim_id,
            _ => panic!("first resolve should execute with the original input"),
        };
        let mut waiter = match registry.begin_io_resolution(key.clone(), 1, None).unwrap() {
            RegistryIoResolution::Wait(waiter) => waiter,
            _ => panic!("second resolve should wait"),
        };

        registry
            .publish_io_resolution_inner(
                key,
                Some(claim_id),
                Ok(vec![
                    IoRemoteRef {
                        node_id: 8,
                        incarnation: 0,
                        data_id: 11,
                        size: 4,
                    },
                    IoRemoteRef {
                        node_id: 8,
                        incarnation: 0,
                        data_id: 12,
                        size: 9,
                    },
                ]),
            )
            .unwrap();
        waiter.changed().await.unwrap();
        let SharedIoResult::Completed(outputs) = waiter.borrow().clone().unwrap() else {
            panic!("waiter should receive completed outputs");
        };
        assert_eq!(12, outputs[1].data_id);
        assert_eq!(9, outputs[1].size);
    }

    #[test]
    fn io_resolve_wire_response_round_trips() {
        let remote = IoRemoteRef {
            node_id: 7,
            incarnation: 13,
            data_id: 11,
            size: 29,
        };
        let responses = [
            IoResolveWireResponse::Execute {
                input: None,
                claim_id: IoClaimId {
                    owner_incarnation: 7,
                    sequence: 1,
                },
            },
            IoResolveWireResponse::Execute {
                input: Some(IoResolveWireInput::Inline(vec![0, 1, 2, 255])),
                claim_id: IoClaimId {
                    owner_incarnation: 7,
                    sequence: 2,
                },
            },
            IoResolveWireResponse::Execute {
                input: Some(IoResolveWireInput::Remote(remote.clone())),
                claim_id: IoClaimId {
                    owner_incarnation: 7,
                    sequence: 3,
                },
            },
            IoResolveWireResponse::Completed {
                data: remote.clone(),
            },
            IoResolveWireResponse::Failed("request failed".to_string()),
            IoResolveWireResponse::Retry,
        ];

        for response in responses {
            let encoded = encode_io_resolve_response(&response);
            assert_eq!(response, decode_io_resolve_response(&encoded).unwrap());
        }

        let request = IoResolveWireRequest {
            key: coordination_key(),
            set_index: 2,
            requester_node_id: 9,
            requester_incarnation: 5,
            original_data: Some(remote.clone()),
        };
        let encoded = encode_io_resolve_request(&request).unwrap();
        let decoded = decode_io_resolve_request(&encoded).unwrap();
        assert_eq!(request.key, decoded.key);
        assert_eq!(request.set_index, decoded.set_index);
        assert_eq!(request.requester_node_id, decoded.requester_node_id);
        assert_eq!(request.requester_incarnation, decoded.requester_incarnation);
        assert_eq!(request.original_data, decoded.original_data);

        let resolved = IoResolvedWireRequest {
            key: coordination_key(),
            claim_id: Some(IoClaimId {
                owner_incarnation: 7,
                sequence: 4,
            }),
            outputs: Ok(vec![remote]),
        };
        let encoded = encode_io_resolved_request(&resolved).unwrap();
        let decoded = decode_io_resolved_request(&encoded).unwrap();
        assert_eq!(resolved.key, decoded.key);
        assert_eq!(resolved.claim_id, decoded.claim_id);
        assert_eq!(resolved.outputs, decoded.outputs);
    }

    #[tokio::test]
    async fn first_io_resolve_inlines_owner_local_input() {
        let registry = ExportRegistry::new(3);
        let expected = b"owner-local request bytes".to_vec();
        let item = DataItem {
            ident: "request".to_string(),
            key: 1,
            data: Position {
                offset: 0,
                size: expected.len(),
            },
        };
        let context =
            Arc::new(ReadOnlyContext::from_boxed(expected.clone().into_boxed_slice()).unwrap());
        let remote = registry.insert_function(&item, context, None);
        let key = coordination_key();
        let resolution = registry
            .begin_io_resolution(
                key.clone(),
                0,
                Some(IoRemoteRef::from_remote(&remote, expected.len())),
            )
            .unwrap();

        let response = registry_resolution_response(&registry, key, resolution, 0)
            .await
            .unwrap();
        assert_eq!(
            IoResolveWireResponse::Execute {
                input: Some(IoResolveWireInput::Inline(expected)),
                claim_id: IoClaimId {
                    owner_incarnation: registry.incarnation,
                    sequence: 1
                },
            },
            response
        );
    }

    #[tokio::test]
    async fn inline_input_failure_releases_claim_and_reports_lost_input() {
        let registry = ExportRegistry::new(3);
        let key = coordination_key();
        let missing = IoRemoteRef {
            node_id: 3,
            incarnation: 0,
            data_id: 999,
            size: 10,
        };
        let winner = registry
            .begin_io_resolution(key.clone(), 0, Some(missing))
            .unwrap();
        let mut waiter = match registry.begin_io_resolution(key.clone(), 1, None).unwrap() {
            RegistryIoResolution::Wait(waiter) => waiter,
            _ => panic!("duplicate resolve should wait"),
        };

        let response = registry_resolution_response(&registry, key.clone(), winner, 0)
            .await
            .unwrap();
        assert!(matches!(response, IoResolveWireResponse::InputLost(_)));
        assert_eq!(
            response,
            decode_io_resolve_response(&encode_io_resolve_response(&response)).unwrap()
        );

        waiter.changed().await.unwrap();
        assert_eq!(Some(SharedIoResult::Retry), waiter.borrow().clone());
        assert!(matches!(
            registry.begin_io_resolution(key, 0, None).unwrap(),
            RegistryIoResolution::Execute(None, _)
        ));
    }

    #[tokio::test]
    async fn released_claim_elects_new_winner_and_stale_release_is_ignored() {
        let registry = ExportRegistry::new(1);
        let key = coordination_key();
        let RegistryIoResolution::Execute(None, first_claim) = registry
            .begin_io_resolution_from_node(key.clone(), 0, 2, 1, None)
            .unwrap()
        else {
            panic!("first resolve should win");
        };
        let mut waiter = match registry
            .begin_io_resolution_from_node(key.clone(), 0, 3, 1, None)
            .unwrap()
        {
            RegistryIoResolution::Wait(waiter) => waiter,
            _ => panic!("second worker should wait"),
        };

        let (decoded_key, decoded_claim) =
            decode_io_release_request(&encode_io_release_request(&key, first_claim).unwrap())
                .unwrap();
        assert_eq!(key, decoded_key);
        assert_eq!(first_claim, decoded_claim);

        registry.release_io_claim(&key, first_claim);
        waiter.changed().await.unwrap();
        assert_eq!(Some(SharedIoResult::Retry), waiter.borrow().clone());

        let RegistryIoResolution::Execute(None, second_claim) = registry
            .begin_io_resolution_from_node(key.clone(), 0, 3, 1, None)
            .unwrap()
        else {
            panic!("released key should elect a new winner");
        };
        assert_ne!(first_claim, second_claim);

        registry.release_io_claim(&key, first_claim);
        assert!(matches!(
            registry
                .begin_io_resolution_from_node(key, 0, 4, 1, None)
                .unwrap(),
            RegistryIoResolution::Wait(_)
        ));
    }

    #[tokio::test]
    async fn first_io_resolve_preserves_third_node_input_reference() {
        let registry = ExportRegistry::new(3);
        let remote = IoRemoteRef {
            node_id: 9,
            incarnation: 0,
            data_id: 4,
            size: 21,
        };
        let key = coordination_key();
        let resolution = registry
            .begin_io_resolution(key.clone(), 0, Some(remote.clone()))
            .unwrap();

        let response = registry_resolution_response(&registry, key, resolution, 0)
            .await
            .unwrap();
        assert_eq!(
            IoResolveWireResponse::Execute {
                input: Some(IoResolveWireInput::Remote(remote)),
                claim_id: IoClaimId {
                    owner_incarnation: registry.incarnation,
                    sequence: 1
                },
            },
            response
        );
    }

    #[tokio::test]
    async fn io_failure_is_terminal_for_waiters_and_later_resolves() {
        let registry = ExportRegistry::new(1);
        let key = coordination_key();
        let claim_id = match registry.begin_io_resolution(key.clone(), 0, None).unwrap() {
            RegistryIoResolution::Execute(None, claim_id) => claim_id,
            _ => panic!("first resolve should execute"),
        };
        let mut waiter = match registry.begin_io_resolution(key.clone(), 1, None).unwrap() {
            RegistryIoResolution::Wait(waiter) => waiter,
            _ => panic!("second resolve should wait"),
        };

        registry
            .publish_io_resolution_inner(
                key.clone(),
                Some(claim_id),
                Err("same failure".to_string()),
            )
            .unwrap();
        waiter.changed().await.unwrap();
        assert_eq!(
            SharedIoResult::Failed("same failure".to_string()),
            waiter.borrow().clone().unwrap()
        );
        assert!(matches!(
            registry.begin_io_resolution(key, 0, None).unwrap(),
            RegistryIoResolution::Failed(error) if error == "same failure"
        ));
    }

    #[test]
    fn completion_before_resolve_is_reused() {
        let registry = ExportRegistry::new(1);
        let key = coordination_key();
        registry
            .publish_io_resolution_inner(
                key.clone(),
                None,
                Ok(vec![IoRemoteRef {
                    node_id: 2,
                    incarnation: 0,
                    data_id: 5,
                    size: 7,
                }]),
            )
            .unwrap();
        assert!(matches!(
            registry.begin_io_resolution(key, 0, None).unwrap(),
            RegistryIoResolution::Completed(data)
                if data.node_id == 2 && data.data_id == 5 && data.size == 7
        ));
    }

    #[test]
    fn recovered_multi_output_resolve_returns_requested_output() {
        let registry = ExportRegistry::new(1);
        let key = coordination_key();
        let recovered_record = IoCompletionRecord {
            id: machine_interface::composition::IoRequestId {
                run_id: key.id.run_id,
                io_path: key.id.io_path.clone(),
                request_item_index: key.id.request_item_index,
            },
            claim_id: None,
            function: key.function,
            outputs: vec![
                IoCompletionOutputSet {
                    set_index: 0,
                    set_name: "headers".to_string(),
                    items: vec![IoCompletionItem {
                        identifier: key.identifier.clone(),
                        key: key.item_key,
                        location: IoCompletionData::Remote {
                            node_id: 8,
                            data_id: 11,
                            size: 4,
                        },
                    }],
                },
                IoCompletionOutputSet {
                    set_index: 1,
                    set_name: "bodies".to_string(),
                    items: vec![IoCompletionItem {
                        identifier: key.identifier.clone(),
                        key: key.item_key,
                        location: IoCompletionData::Remote {
                            node_id: 8,
                            data_id: 12,
                            size: 9,
                        },
                    }],
                },
            ],
        };
        machine_interface::function_driver::system_driver::recovery_log::install_recovered_io_records(
            key.id.run_id,
            vec![recovered_record],
        )
        .unwrap();

        let resolution = registry.begin_io_resolution(key.clone(), 1, None).unwrap();
        machine_interface::function_driver::system_driver::recovery_log::clear_recovered_io(
            key.id.run_id,
        );

        assert!(matches!(
            resolution,
            RegistryIoResolution::Completed(data)
                if data.node_id == 8 && data.data_id == 12 && data.size == 9
        ));
    }

    #[test]
    fn disconnected_waiter_does_not_block_completion() {
        let registry = ExportRegistry::new(1);
        let key = coordination_key();
        let claim_id = match registry.begin_io_resolution(key.clone(), 0, None).unwrap() {
            RegistryIoResolution::Execute(None, claim_id) => claim_id,
            _ => panic!("first resolve should execute"),
        };
        let waiter = registry.begin_io_resolution(key.clone(), 1, None).unwrap();
        assert!(matches!(waiter, RegistryIoResolution::Wait(_)));
        drop(waiter);

        registry
            .publish_io_resolution_inner(
                key.clone(),
                Some(claim_id),
                Ok(vec![
                    IoRemoteRef {
                        node_id: 4,
                        incarnation: 0,
                        data_id: 1,
                        size: 2,
                    },
                    IoRemoteRef {
                        node_id: 4,
                        incarnation: 0,
                        data_id: 2,
                        size: 3,
                    },
                ]),
            )
            .unwrap();
        assert!(matches!(
            registry.begin_io_resolution(key, 1, None).unwrap(),
            RegistryIoResolution::Completed(data) if data.data_id == 2
        ));
    }

    #[tokio::test]
    async fn resolve_for_finished_or_unknown_run_is_rejected() {
        use machine_interface::function_driver::system_driver::recovery_log::deactivate_async_run_logging;

        let registry = ExportRegistry::new(1);
        let key = coordination_key();
        assert!(matches!(
            registry.begin_io_resolution(key.clone(), 0, None).unwrap(),
            RegistryIoResolution::Execute(_, _)
        ));

        deactivate_async_run_logging(key.id.run_id).await;
        let mut late = key.clone();
        late.id.io_path = vec![18].into();
        assert!(matches!(
            registry.begin_io_resolution(late, 0, None).unwrap(),
            RegistryIoResolution::Failed(_)
        ));

        // A restarted owner has not resumed the run, or never knew it.
        let mut unknown = key;
        unknown.id.run_id = RunId::now_v7();
        assert!(matches!(
            ExportRegistry::new(1)
                .begin_io_resolution(unknown, 0, None)
                .unwrap(),
            RegistryIoResolution::Failed(_)
        ));
    }

    #[tokio::test]
    async fn disconnected_running_worker_releases_one_new_winner() {
        let registry = ExportRegistry::new(1);
        let key = coordination_key();
        assert!(matches!(
            registry
                .begin_io_resolution_from_node(key.clone(), 0, 2, 1, None)
                .unwrap(),
            RegistryIoResolution::Execute(None, _)
        ));
        let mut old_waiter = match registry
            .begin_io_resolution_from_node(key.clone(), 0, 3, 1, None)
            .unwrap()
        {
            RegistryIoResolution::Wait(waiter) => waiter,
            _ => panic!("second worker should wait"),
        };

        let (session, _) = registry.node_connected(2, 1);
        assert!(registry.io_node_disconnected(2, session));
        registry.expire_io_node(2, session);
        old_waiter.changed().await.unwrap();
        assert_eq!(Some(SharedIoResult::Retry), old_waiter.borrow().clone());

        assert!(matches!(
            registry
                .begin_io_resolution_from_node(key.clone(), 0, 3, 1, None)
                .unwrap(),
            RegistryIoResolution::Execute(None, _)
        ));
        assert!(matches!(
            registry
                .begin_io_resolution_from_node(key, 0, 4, 1, None)
                .unwrap(),
            RegistryIoResolution::Wait(_)
        ));
    }

    #[tokio::test]
    async fn waiters_park_while_the_claim_holder_is_disconnected() {
        let registry = ExportRegistry::new(1);
        let key = coordination_key();
        let (session, _) = registry.node_connected(2, 1);
        assert!(matches!(
            registry
                .begin_io_resolution_from_node(key.clone(), 0, 2, 1, None)
                .unwrap(),
            RegistryIoResolution::Execute(None, _)
        ));
        let wait_in_background = |requester: u64| {
            let registry = registry.clone();
            let key = key.clone();
            let resolution = registry
                .begin_io_resolution_from_node(key.clone(), 0, requester, 1, None)
                .unwrap();
            tokio::spawn(async move {
                registry_resolution_response(&registry, key, resolution, 0).await
            })
        };

        let waiter = wait_in_background(3);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        registry.node_lost(2, session);
        assert!(registry.is_node_lost(2));
        assert_eq!(registry.unavailable_io_holder(&key.id), None);
        assert!(!waiter.is_finished());
        assert!(registry.io_node_disconnected(2, session));
        assert!(matches!(
            waiter.await.unwrap().unwrap(),
            IoResolveWireResponse::Unavailable(_)
        ));

        assert!(matches!(
            wait_in_background(4).await.unwrap().unwrap(),
            IoResolveWireResponse::Unavailable(_)
        ));

        registry.node_connected(2, 1);
        let waiter = wait_in_background(4);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!waiter.is_finished());
        waiter.abort();
    }

    #[tokio::test]
    async fn owner_restart_replays_durable_worker_completion_before_election() {
        configure_test_recovery_log();
        let key = submitted_coordination_key().await;
        let old_owner = ExportRegistry::new(1);
        let (root, worker) = registry_for_test("owner-restart-journal").await;
        let old_claim = match old_owner
            .begin_io_resolution_from_node(key.clone(), 0, worker.node_id, worker.incarnation, None)
            .unwrap()
        {
            RegistryIoResolution::Execute(_, claim) => claim,
            _ => panic!("first worker should get a claim"),
        };
        let exports = worker
            .insert_durable_outputs_async(
                key.id.run_id,
                vec![completed_test_output(10), completed_test_output(20)],
                None,
            )
            .await
            .unwrap();
        let completion = completion_record(&key, &exports.references, Some(old_claim));
        worker
            .append_io_completion_record(&completion, None)
            .await
            .unwrap();
        worker.finish_durable_export_batch(exports.batch_id);

        let owner = ExportRegistry::new(old_owner.node_id);
        owner.prepare_io_recovery([worker.node_id], [key.id.run_id]);
        assert!(matches!(
            owner.begin_io_resolution(key.clone(), 0, None).unwrap(),
            RegistryIoResolution::WaitForReplay(_)
        ));
        let (session, _) = owner.node_connected(worker.node_id, worker.incarnation);
        let journal = worker.pending_io_completion_records();
        assert_eq!(journal.len(), 1);
        assert_eq!(
            owner
                .accept_io_completion_delivery(&journal[0])
                .await
                .unwrap(),
            IoCompletionDisposition::Retain
        );
        owner.complete_io_replay(worker.node_id, session);
        assert!(matches!(
            owner.begin_io_resolution(key, 0, None).unwrap(),
            RegistryIoResolution::Completed(_)
        ));

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn restarted_worker_keeps_old_claim_until_journal_replay() {
        let owner = ExportRegistry::new(1);
        let key = coordination_key();
        let (old, _) = owner.node_connected(2, 1);
        assert!(matches!(
            owner
                .begin_io_resolution_from_node(key.clone(), 0, 2, 1, None)
                .unwrap(),
            RegistryIoResolution::Execute(_, _)
        ));
        let (restarted, previous) = owner.node_connected(2, 2);
        assert_eq!(previous, Some(1));
        owner.node_lost(2, old);
        assert!(!owner.is_node_lost(2));
        assert!(!owner.io_node_disconnected(2, old));
        owner.complete_io_replay(2, old);
        assert!(matches!(
            owner.begin_io_resolution(key.clone(), 0, None).unwrap(),
            RegistryIoResolution::Wait(_)
        ));
        owner.complete_io_replay(2, restarted);
        assert!(matches!(
            owner.begin_io_resolution(key, 0, None).unwrap(),
            RegistryIoResolution::Execute(_, _)
        ));
    }

    #[test]
    fn superseded_incarnation_deadline_survives_queue_reconnects() {
        let owner = ExportRegistry::new(1);
        let old_key = coordination_key();
        let mut current_key = old_key.clone();
        current_key.id.request_item_index += 1;

        owner.node_connected(2, 1);
        owner
            .begin_io_resolution_from_node(old_key.clone(), 0, 2, 1, None)
            .unwrap();
        let (first_session, superseded) = owner.node_connected(2, 2);
        assert!(owner.io_node_disconnected(2, first_session));
        let (_, superseded_on_reconnect) = owner.node_connected(2, 2);
        assert_eq!(superseded_on_reconnect, None);
        owner
            .begin_io_resolution_from_node(current_key.clone(), 0, 2, 2, None)
            .unwrap();

        owner.expire_previous_io_claims(2, superseded.unwrap());
        assert!(matches!(
            owner.begin_io_resolution(old_key, 0, None).unwrap(),
            RegistryIoResolution::Execute(_, _)
        ));
        assert!(matches!(
            owner.begin_io_resolution(current_key, 0, None).unwrap(),
            RegistryIoResolution::Wait(_)
        ));
    }

    #[tokio::test]
    async fn replay_timeout_grants_replacement_without_reusing_old_claim() {
        let key = coordination_key();
        let old_owner = ExportRegistry::new(1);
        let old_claim = match old_owner.begin_io_resolution(key.clone(), 0, None).unwrap() {
            RegistryIoResolution::Execute(_, claim) => claim,
            _ => panic!("old owner should grant the first claim"),
        };
        let owner = ExportRegistry::new(1);
        owner.prepare_io_recovery([2], [key.id.run_id]);
        owner.finish_io_recovery_on_timeout(Duration::ZERO).await;
        let replacement = match owner.begin_io_resolution(key.clone(), 0, None).unwrap() {
            RegistryIoResolution::Execute(_, claim) => claim,
            _ => panic!("owner should grant a replacement after timeout"),
        };
        assert_eq!(old_claim.sequence, replacement.sequence);
        assert_ne!(old_claim.owner_incarnation, replacement.owner_incarnation);
        assert_eq!(
            owner
                .begin_io_commit(&key, Some(old_claim), &Ok(Vec::new()))
                .await
                .unwrap(),
            IoCommitDecision::Rejected
        );
    }

    #[tokio::test]
    async fn coordinated_output_survives_registry_restart() {
        configure_test_recovery_log();
        let test_root = std::env::temp_dir().join(format!(
            "dandelion-coordinated-io-restart-test-{}",
            RunId::now_v7()
        ));
        let node_id = 7;
        let registry = ExportRegistry::with_durable_storage(node_id, &test_root)
            .await
            .unwrap();
        let client = HttpRemoteDataClient::new(BTreeMap::new(), registry.clone());
        let key = coordination_key();
        machine_interface::function_driver::system_driver::recovery_log::append_run_log_line(
            key.id.run_id,
            &format!(
                "event=invocation_submitted run_id={} request_len=0 request_b64= is_cold=false\n",
                key.id.run_id
            ),
        )
        .await
        .unwrap();
        let claim_id = match registry.begin_io_resolution(key.clone(), 0, None).unwrap() {
            RegistryIoResolution::Execute(None, claim_id) => claim_id,
            _ => panic!("first resolve should execute"),
        };

        let expected = b"durable synchronous IO output".to_vec();
        let output = IoCompletedOutput {
            item: DataItem {
                ident: key.identifier.clone(),
                key: u32::try_from(key.item_key).unwrap(),
                data: Position {
                    offset: 0,
                    size: expected.len(),
                },
            },
            context: Arc::new(
                ReadOnlyContext::from_boxed(expected.clone().into_boxed_slice()).unwrap(),
            ),
        };
        #[cfg(feature = "timestamp")]
        let recorder = Recorder::new(
            key.id.run_id,
            Arc::new("IO:HTTP:0:0000000000000000".to_string()),
            std::time::Instant::now(),
        );
        client
            .publish_io_resolution(IoCoordinationCompletion {
                owner_node_id: node_id,
                key: key.clone(),
                outcome: IoCompletionOutcome::Completed(vec![output]),
                #[cfg(feature = "timestamp")]
                recorder: Some(recorder.clone()),
                #[cfg(not(feature = "timestamp"))]
                recorder: None,
                claim_id: Some(claim_id),
            })
            .await
            .unwrap();

        #[cfg(feature = "timestamp")]
        {
            assert_ne!(
                recorder.get_timestamp(RecordPoint::IoOutputExportEnd),
                Duration::ZERO
            );
            assert_ne!(
                recorder.get_timestamp(RecordPoint::IoPayloadEncodeEnd),
                Duration::ZERO
            );
            assert_ne!(
                recorder.get_timestamp(RecordPoint::IoJournalEnd),
                Duration::ZERO
            );
            assert_ne!(
                recorder.get_timestamp(RecordPoint::IoOwnerApprovalEnd),
                Duration::ZERO
            );
        }

        assert!(registry.pending_io_completion_records().is_empty());
        assert!(!fs::try_exists(
            test_root
                .join(node_id.to_string())
                .join(IO_COMPLETION_JOURNAL_FILE)
        )
        .await
        .unwrap());
        let run_log =
            machine_interface::function_driver::system_driver::recovery_log::read_run_log(
                key.id.run_id,
            )
            .await
            .unwrap();
        assert!(run_log.contains("event=io_function_completed "));

        let remote = match registry.begin_io_resolution(key, 0, None).unwrap() {
            RegistryIoResolution::Completed(remote) => remote,
            _ => panic!("owner should retain the completed durable reference"),
        };
        assert!(is_durable_data_id(remote.data_id));
        drop(client);
        drop(registry);

        let restored = ExportRegistry::with_durable_storage(node_id, &test_root)
            .await
            .unwrap();
        let (context, position) = restored.fetch_context(remote.data_id).unwrap();
        assert_eq!(expected, context_bytes(context.as_ref(), position));
        fs::remove_dir_all(test_root).await.unwrap();
    }

    #[tokio::test]
    async fn clearing_coordination_deletes_durable_winner_outputs() {
        configure_test_recovery_log();
        let test_root = std::env::temp_dir().join(format!(
            "dandelion-coordinated-cleanup-test-{}",
            RunId::now_v7()
        ));
        let node_id = 8;
        let registry = ExportRegistry::with_durable_storage(node_id, &test_root)
            .await
            .unwrap();
        let client = HttpRemoteDataClient::new(BTreeMap::new(), registry.clone());
        let key = submitted_coordination_key().await;
        let claim_id = match registry.begin_io_resolution(key.clone(), 0, None).unwrap() {
            RegistryIoResolution::Execute(None, claim_id) => claim_id,
            _ => panic!("first resolve should execute"),
        };

        let bytes = b"temporary coordinated output".to_vec();
        client
            .publish_io_resolution(IoCoordinationCompletion {
                owner_node_id: node_id,
                key: key.clone(),
                outcome: IoCompletionOutcome::Completed(vec![IoCompletedOutput {
                    item: DataItem {
                        ident: key.identifier.clone(),
                        key: u32::try_from(key.item_key).unwrap(),
                        data: Position {
                            offset: 0,
                            size: bytes.len(),
                        },
                    },
                    context: Arc::new(
                        ReadOnlyContext::from_boxed(bytes.into_boxed_slice()).unwrap(),
                    ),
                }]),
                recorder: None,
                claim_id: Some(claim_id),
            })
            .await
            .unwrap();
        let remote = match registry.begin_io_resolution(key.clone(), 0, None).unwrap() {
            RegistryIoResolution::Completed(remote) => remote,
            _ => panic!("completion should be stored"),
        };
        let path = durable_data_path(&test_root.join(node_id.to_string()), remote.data_id);
        assert!(fs::try_exists(&path).await.unwrap());

        client.clear_io_coordination(key.id.run_id).await.unwrap();
        assert!(!fs::try_exists(&path).await.unwrap());
        assert!(!registry
            .inner
            .lock()
            .unwrap()
            .io_resolutions
            .contains_key(&key.id));
        fs::remove_dir_all(test_root).await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_invocation_rejects_a_late_durable_batch() {
        let test_root = std::env::temp_dir().join(format!(
            "dandelion-cancelled-batch-test-{}",
            RunId::now_v7()
        ));
        let node_id = 9;
        let registry = ExportRegistry::with_durable_storage(node_id, &test_root)
            .await
            .unwrap();
        let key = coordination_key();
        registry.begin_io_resolution(key.clone(), 0, None).unwrap();
        let (batch_id, directory, data_ids) = registry
            .reserve_durable_export_batch(key.id.run_id, 2)
            .await
            .unwrap();
        let outputs = data_ids
            .iter()
            .enumerate()
            .map(|(index, data_id)| PreparedDurableOutput {
                data_id: *data_id,
                size: 1,
                bytes: vec![index as u8],
            })
            .collect::<Vec<_>>();
        let outputs = write_durable_export_batch(&directory, outputs)
            .await
            .unwrap();

        let cancelled_outputs = registry.cancel_io_coordination(key.id.run_id);

        assert_eq!(cancelled_outputs.len(), 2);
        assert!(registry
            .commit_durable_export_batch(batch_id, outputs)
            .is_err());
        cleanup_durable_export_files(&directory, &data_ids)
            .await
            .unwrap();
        assert_eq!(
            registry
                .publish_io_resolution_inner(key.clone(), None, Ok(Vec::new()))
                .unwrap(),
            IoCommitDecision::Rejected
        );
        let (url, server) = spawn_test_data_server(registry.clone()).await;
        let late_completion = IoResolvedWireRequest {
            key: key.clone(),
            claim_id: None,
            outputs: Err("late error".to_string()),
        };
        let response = reqwest::Client::new()
            .post(format!("{}/io/resolved", url))
            .body(encode_io_resolved_request(&late_completion).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        server.abort();
        assert!(data_ids
            .iter()
            .all(|data_id| registry.fetch_context(*data_id).is_err()));
        fs::remove_dir_all(test_root).await.unwrap();
    }

    #[tokio::test]
    async fn durable_export_survives_registry_restart() {
        let test_root =
            std::env::temp_dir().join(format!("dandelion-durable-export-test-{}", RunId::now_v7()));
        let node_id = 7;
        let expected = b"durable remote result".to_vec();
        let item = DataItem {
            ident: "result".to_string(),
            key: 0,
            data: Position {
                offset: 0,
                size: expected.len(),
            },
        };

        let registry = ExportRegistry::with_durable_storage(node_id, &test_root)
            .await
            .unwrap();
        let context =
            Arc::new(ReadOnlyContext::from_boxed(expected.clone().into_boxed_slice()).unwrap());
        let remote = registry
            .insert_durable_function(&item, context)
            .await
            .unwrap();
        assert!(is_durable_data_id(remote.data_id));
        drop(registry);

        let restored = ExportRegistry::with_durable_storage(node_id, &test_root)
            .await
            .unwrap();
        let (context, position) = restored.fetch_context(remote.data_id).unwrap();
        let mut actual = vec![0; position.size];
        context.read(position.offset, &mut actual).unwrap();
        assert_eq!(expected, actual);

        fs::remove_dir_all(&test_root).await.unwrap();
    }

    #[tokio::test]
    async fn ordinary_delete_releases_durable_export_idempotently() {
        let test_root =
            std::env::temp_dir().join(format!("dandelion-durable-delete-test-{}", RunId::now_v7()));
        let node_id = 8;
        let expected = b"delete durable remote result".to_vec();
        let item = DataItem {
            ident: "result".to_string(),
            key: 0,
            data: Position {
                offset: 0,
                size: expected.len(),
            },
        };

        let registry = ExportRegistry::with_durable_storage(node_id, &test_root)
            .await
            .unwrap();
        let context = Arc::new(ReadOnlyContext::from_boxed(expected.into_boxed_slice()).unwrap());
        let remote = registry
            .insert_durable_function(&item, context)
            .await
            .unwrap();
        let data_path = durable_data_path(&test_root.join(node_id.to_string()), remote.data_id);
        assert!(fs::try_exists(&data_path).await.unwrap());

        registry.delete_exported_data(remote.data_id).await.unwrap();
        assert!(!fs::try_exists(&data_path).await.unwrap());
        registry.delete_exported_data(remote.data_id).await.unwrap();

        fs::remove_dir_all(&test_root).await.unwrap();
    }
}
