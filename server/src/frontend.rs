#[cfg(feature = "at-least-once")]
use std::time::Duration;

use bytes::Bytes;
#[cfg(feature = "at-least-once")]
use dandelion_commons::MultinodeError;
#[cfg(feature = "at-least-once")]
use dandelion_commons::RunId;
use dandelion_commons::{
    err_dandelion, records::Recorder, CompositionError, DandelionError, DandelionResult,
    FrontendError, FunctionRegistryError,
};
use dandelion_server::{
    serialize_bson_response, AsyncInvocationAcceptedResponse, AsyncInvocationState, DandelionBody,
};
use dispatcher::dispatcher::Dispatcher;
use http_body_util::BodyExt;
use hyper::{
    body::{Body, Incoming},
    service::service_fn,
    Request, Response, StatusCode,
};
use log::{debug, error, info, trace, warn};
#[cfg(feature = "at-least-once")]
use machine_interface::composition::get_remote_data_client;
use machine_interface::{
    composition::{CompositionSet, LocalCompositionSet},
    function_driver::{
        system_driver::{async_io_policy, IoReferencePolicy, UncoordinatedIo},
        Metadata,
    },
    machine_config::EngineType,
    memory_domain::bytes_context::BytesContext,
};
use serde::Deserialize;
use std::{
    convert::Infallible, io::Write, net::SocketAddr, path::PathBuf, println, sync::Arc,
    time::Instant,
};
use tokio::{
    net::TcpListener,
    signal::unix::SignalKind,
    sync::{oneshot, watch},
};

#[cfg(feature = "at-least-once")]
const IO_EXPORT_CLEANUP_TIMEOUT: Duration = Duration::from_secs(30);

#[cfg(feature = "at-least-once")]
#[derive(Clone, Copy, Debug)]
pub struct RestartPolicy {
    pub max_restart_attempts: u32,
    pub backoff_start: Duration,
    pub backoff_max: Duration,
}

#[cfg(feature = "at-least-once")]
static RESTART_POLICY: std::sync::OnceLock<RestartPolicy> = std::sync::OnceLock::new();

#[cfg(feature = "at-least-once")]
pub fn set_restart_policy(policy: RestartPolicy) {
    RESTART_POLICY
        .set(policy)
        .expect("Restart policy should only be set once");
}

#[cfg(feature = "at-least-once")]
fn restart_policy() -> &'static RestartPolicy {
    RESTART_POLICY
        .get()
        .expect("Restart policy should be set before async invocations run")
}

fn default_path() -> String {
    String::new()
}

//----------------------------------------
// user function/composition registration

/// Struct containing registration information for new function
#[derive(Debug, Deserialize)]
struct RegisterFunction {
    /// String name of the function
    name: String,
    /// Default size for context to allocate to execute function
    context_size: u64,
    /// Which engine the function should be executed on
    engine_type: String,
    /// Optional local path to the binary if it is already on local disc
    #[serde(default = "default_path")]
    local_path: String,
    /// Binary representation of the function, ignored if a local path is given
    binary: Vec<u8>,
    /// Metadata for the sets and optionally static items to pass into the function for that set
    input_sets: Vec<(String, Option<Vec<(String, Vec<u8>)>>)>,
    /// output set names
    output_sets: Vec<String>,
    /// The minimum size the largest set of a group of any sets should have. If given (i.e. has a
    /// value of > 0) the JoinIterator will combine any sets to achieve this size best-effort.
    #[serde(default)]
    min_set_bytes: Vec<usize>,
}

async fn handle_function_registration(
    req: Request<Incoming>,
    dispatcher: &'static Dispatcher,
    folder_path: &'static str,
) -> DandelionResult<DandelionBody> {
    let bytes = req
        .collect()
        .await
        .expect("Failed to extract body from function registration")
        .to_bytes();

    // find first line end character
    let request_map: RegisterFunction =
        bson::from_slice(&bytes).expect("Should be able to deserialize request");

    run_blocking(move || register_function(request_map, dispatcher, folder_path)).await?;
    Ok(DandelionBody::from_vec(
        "Function registered".as_bytes().to_vec(),
    ))
}

/// Runs registration work that writes and flushes files on the blocking thread pool.
async fn run_blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    match tokio::task::spawn_blocking(work).await {
        Ok(result) => result,
        Err(error) => std::panic::resume_unwind(error.into_panic()),
    }
}

fn register_function(
    request_map: RegisterFunction,
    dispatcher: &'static Dispatcher,
    folder_path: &'static str,
) -> DandelionResult<()> {
    // if local is present ignore the binary
    let path_string = if !request_map.local_path.is_empty() {
        // check that file exists
        if let Err(err) = std::fs::File::open(&request_map.local_path) {
            return err_dandelion!(DandelionError::RequestError(FrontendError::InvalidRequest(
                format!("Tried to register function with local path, but failed to open file with error {}",
                err),
            )));
        };
        request_map.local_path
    } else {
        // write function to file
        std::fs::create_dir_all(folder_path).unwrap();
        let mut path_buff = PathBuf::from(folder_path);
        path_buff.push(request_map.name.clone());
        let mut function_file = std::fs::File::create(path_buff.clone())
            .expect("Failed to create file for registering function");
        function_file
            .write_all(&request_map.binary)
            .expect("Failed to write file with content for registering");
        path_buff.to_str().unwrap().to_string()
    };

    // TODO: move to machine config
    let engine_type = match request_map.engine_type.as_str() {
        #[cfg(feature = "mmu")]
        "Process" => EngineType::Process,
        #[cfg(feature = "kvm")]
        "Kvm" => EngineType::Kvm,
        #[cfg(feature = "cheri")]
        "Cheri" => EngineType::Cheri,
        unkown => panic!("Unkown engine type string {}", unkown),
    };
    let input_sets = request_map
        .input_sets
        .into_iter()
        .map(|(name, data)| (name, data.map(LocalCompositionSet::from_byte_items)))
        .collect();

    let metadata = Metadata {
        input_sets,
        output_sets: request_map.output_sets,
        min_set_bytes: request_map.min_set_bytes,
    };
    dispatcher.insert_function(
        request_map.name,
        engine_type,
        request_map.context_size as usize,
        path_string,
        metadata,
    )
}

#[derive(Debug, Deserialize)]
struct RegisterChain {
    composition: String,
}

async fn handle_composition_registration(
    req: Request<Incoming>,
    dispatcher: &'static Dispatcher,
) -> DandelionResult<DandelionBody> {
    let bytes = req
        .collect()
        .await
        .expect("Failed to extract body from function registration")
        .to_bytes();

    // find first line end character
    let request_map: RegisterChain =
        bson::from_slice(&bytes).expect("Should be able to deserialize request");

    match run_blocking(move || dispatcher.insert_compositions(request_map.composition)).await {
        Ok(()) => Ok(DandelionBody::from_vec(
            "Function registered".as_bytes().to_vec(),
        )),
        Err(insertion_err) => Err(insertion_err),
    }
}

async fn handle_function_export(
    path: &str,
    dispatcher: &'static Dispatcher,
) -> DandelionResult<DandelionBody> {
    let function_name = path.strip_prefix("/internal/function/").ok_or_else(|| {
        dandelion_commons::dandelion_err!(DandelionError::RequestError(
            FrontendError::InvalidRequest(format!("Invalid function export path {}", path))
        ))
    })?;
    let exported = dispatcher.export_function(function_name.to_string())?;
    Ok(DandelionBody::from_vec(
        serde_json::to_vec(&exported).expect("Failed to serialize exported function"),
    ))
}

//----------------
// user invoction

struct ParsedInvocationRequest {
    // TODO make single enum, so we cannot have the None None or Some Some case
    had_function_name: bool,
    function_id: Arc<String>,
    composition: Option<String>,
    inputs: Vec<Option<CompositionSet>>,
    recorder: Recorder,
    #[cfg(feature = "at-least-once")]
    raw_request_bytes: Vec<u8>,
}

fn build_parsed_invocation_request(
    function_name: Option<String>,
    composition: Option<String>,
    request_context: machine_interface::memory_domain::Context,
    run_id: dandelion_commons::RunId,
    start_time: Instant,
    raw_request_bytes: Vec<u8>,
) -> ParsedInvocationRequest {
    #[cfg(not(feature = "at-least-once"))]
    let _ = raw_request_bytes;
    let had_function_name = function_name.is_some();
    let function_id = Arc::new(function_name.unwrap_or_else(|| String::from("Composition")));
    let mut recorder = Recorder::new(run_id, function_id.clone(), start_time);
    recorder.record(dandelion_commons::records::RecordPoint::DeserializationEnd);
    debug!("finished creating request context");

    // TODO match set names to assign sets to composition sets
    // map sets in the order they are in the request
    let request_number = request_context.content.len();
    debug!("Request number of request_context: {}", request_number);
    let inputs = CompositionSet::from_context(request_context)
        .into_iter()
        .collect::<Vec<_>>();

    ParsedInvocationRequest {
        had_function_name,
        function_id,
        composition,
        inputs,
        recorder,
        #[cfg(feature = "at-least-once")]
        raw_request_bytes,
    }
}

async fn parse_persisted_async_invocation_request_bytes(
    raw_request_bytes: Vec<u8>,
    run_id: dandelion_commons::RunId,
) -> DandelionResult<ParsedInvocationRequest> {
    let start_time = Instant::now();

    // from context from frame bytes
    let (function_name, composition, request_context) = match BytesContext::from_bytes_vec(
        vec![Bytes::from(raw_request_bytes.clone())],
        raw_request_bytes.len(),
    )
    .await
    {
        Ok(parsed_request) => parsed_request,
        Err(parse_error) => {
            warn!("request parsing failed with: {:?}", parse_error);
            return Err(parse_error);
        }
    };
    Ok(build_parsed_invocation_request(
        function_name,
        composition,
        request_context,
        run_id,
        start_time,
        raw_request_bytes,
    ))
}

async fn parse_invocation_request(
    req: Request<Incoming>,
) -> DandelionResult<ParsedInvocationRequest> {
    debug!("Starting to serve request");
    // UUID v7 is roughly time-ordered and lexicographically sortable
    let run_id = dandelion_commons::RunId::now_v7();
    let start_time = Instant::now();

    // pull all frames from the network
    let mut incomming = req.into_body();
    let mut body_pin = std::pin::Pin::new(&mut incomming);
    let mut frame_data = Vec::new();
    let mut total_size = 0usize;
    loop {
        if let Some(frame_result) =
            futures::future::poll_fn(|cx| body_pin.as_mut().poll_frame(cx)).await
        {
            let data_frame = frame_result.unwrap().into_data().unwrap();
            total_size += data_frame.len();
            frame_data.push(data_frame);
        } else if body_pin.is_end_stream() {
            break;
        }
    }

    let (function_name, composition, request_context) =
        match BytesContext::from_bytes_vec(frame_data, total_size).await {
            Ok(parsed_request) => parsed_request,
            Err(parse_error) => {
                warn!("request parsing failed with: {:?}", parse_error);
                return Err(parse_error);
            }
        };

    Ok(build_parsed_invocation_request(
        function_name,
        composition,
        request_context,
        run_id,
        start_time,
        Vec::new(),
    ))
}

async fn parse_async_invocation_request(
    req: Request<Incoming>,
) -> DandelionResult<ParsedInvocationRequest> {
    debug!("Starting to serve request");
    let raw_request_bytes = req
        .collect()
        .await
        .expect("Failed to extract body from invocation request")
        .to_bytes()
        .to_vec();
    // UUID v7 is roughly time-ordered and lexicographically sortable
    let run_id = dandelion_commons::RunId::now_v7();
    parse_persisted_async_invocation_request_bytes(raw_request_bytes, run_id).await
}

async fn dispatch_invocation<P: IoReferencePolicy + Send + 'static>(
    is_cold: bool,
    parsed: ParsedInvocationRequest,
    dispatcher: &'static Dispatcher,
    io_policy: P,
) -> DandelionResult<(Vec<Option<LocalCompositionSet>>, Recorder)> {
    let ParsedInvocationRequest {
        had_function_name,
        function_id,
        composition,
        inputs,
        recorder,
        #[cfg(feature = "at-least-once")]
            raw_request_bytes: _,
    } = parsed;

    // want a 1 to 1 mapping of all outputs the functions gives as long as we don't add user input on what they want
    if had_function_name {
        dispatcher
            .queue_function_by_name(function_id, inputs, is_cold, io_policy, recorder)
            .await
    } else {
        dispatcher
            .queue_unregistered_composition(
                composition
                    .expect("Did not get a service name nor a composition description in request"),
                inputs,
                !is_cold,
                io_policy,
                recorder,
            )
            .await
    }
}

async fn handle_request(
    is_cold: bool,
    req: Request<Incoming>,
    dispatcher: &'static Dispatcher,
) -> DandelionResult<DandelionBody> {
    let parsed = parse_invocation_request(req).await?;
    let (function_output, recorder) =
        dispatch_invocation(is_cold, parsed, dispatcher, UncoordinatedIo).await?;

    let response_body = dandelion_server::DandelionBody::new(function_output, &recorder);

    debug!("finished creating response body");
    #[cfg(feature = "archive")]
    TRACING_ARCHIVE.get().unwrap().insert_recorder(recorder);

    Ok(response_body)
}

async fn handle_async_request(
    is_cold: bool,
    req: Request<Incoming>,
    dispatcher: &'static Dispatcher,
) -> DandelionResult<DandelionBody> {
    // TODO: check if this is slowing us down and if we need to persist/parse everything in the request
    let parsed = parse_async_invocation_request(req).await?;
    let run_id = parsed.recorder.run_id();

    #[cfg(feature = "at-least-once")]
    {
        crate::async_invocation::persist_submitted(run_id, &parsed.raw_request_bytes, is_cold)
            .await?;
        info!("Async invocation {} accepted and persisted", run_id);
    }
    spawn_async_invocation(dispatcher, is_cold, parsed);

    Ok(DandelionBody::from_vec(serialize_bson_response(
        &AsyncInvocationAcceptedResponse {
            run_id,
            state: AsyncInvocationState::Running,
        },
    )))
}

#[cfg(feature = "at-least-once")]
fn parse_run_id(path: &str) -> DandelionResult<dandelion_commons::RunId> {
    dandelion_commons::RunId::parse_str(path).map_err(|_| {
        dandelion_commons::dandelion_err!(DandelionError::RequestError(
            FrontendError::InvalidRequest(format!("Invalid run id {}", path))
        ))
    })
}

#[cfg(feature = "at-least-once")]
async fn handle_async_status(path: &str) -> DandelionResult<DandelionBody> {
    let run_id = parse_run_id(path)?;
    let status = crate::async_invocation::load_status(run_id).await?;
    Ok(DandelionBody::from_vec(serialize_bson_response(&status)))
}

#[cfg(feature = "at-least-once")]
fn async_result_should_wait(query: Option<&str>) -> bool {
    query
        .map(|query| {
            query
                .split('&')
                .find_map(|parameter| {
                    let (name, value) = parameter.split_once('=')?;
                    (name == "wait").then_some(value == "true")
                })
                .unwrap_or(false)
        })
        .unwrap_or(false)
}

#[cfg(feature = "at-least-once")]
async fn handle_async_result(
    path: &str,
    wait: bool,
) -> DandelionResult<(StatusCode, DandelionBody)> {
    let run_id = parse_run_id(path)?;
    let result = if wait {
        crate::async_invocation::wait_for_result(run_id).await?
    } else {
        crate::async_invocation::load_result(run_id).await?
    };
    match result {
        Some(result) => Ok((StatusCode::OK, DandelionBody::from_vec(result))),
        None => {
            let status = crate::async_invocation::load_status(run_id).await?;
            Ok((
                StatusCode::ACCEPTED,
                DandelionBody::from_vec(serialize_bson_response(&status)),
            ))
        }
    }
}

async fn dispatch_async_invocation(
    is_cold: bool,
    parsed: ParsedInvocationRequest,
    dispatcher: &'static Dispatcher,
) -> DandelionResult<(Vec<Option<LocalCompositionSet>>, Recorder)> {
    let run_id = parsed.recorder.run_id();
    dispatch_invocation(is_cold, parsed, dispatcher, async_io_policy(run_id)).await
}

#[cfg(not(feature = "at-least-once"))]
fn spawn_async_invocation(
    dispatcher: &'static Dispatcher,
    is_cold: bool,
    parsed: ParsedInvocationRequest,
) {
    let run_id = parsed.recorder.run_id();
    tokio::spawn(async move {
        if let Err(err) = dispatch_async_invocation(is_cold, parsed, dispatcher).await {
            error!("Async invocation {} failed: {}", run_id, err);
        }
    });
}

#[cfg(feature = "at-least-once")]
fn spawn_async_invocation(
    dispatcher: &'static Dispatcher,
    is_cold: bool,
    parsed: ParsedInvocationRequest,
) {
    spawn_async_invocation_attempt(dispatcher, is_cold, parsed, 0);
}

#[cfg(feature = "at-least-once")]
fn retry_backoff(attempt: u32) -> Duration {
    let policy = restart_policy();
    policy
        .backoff_start
        .saturating_mul(2u32.checked_pow(attempt).unwrap_or(u32::MAX))
        .min(policy.backoff_max)
}

#[cfg(feature = "at-least-once")]
async fn persist_with_retry<F, Fut>(run_id: RunId, mut persist: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = DandelionResult<()>>,
{
    // The outcome is decided, so the owner no longer elects winners for this run.
    machine_interface::function_driver::system_driver::recovery_log::deactivate_async_run_logging(
        run_id,
    )
    .await;
    let mut attempt = 0u32;
    while let Err(err) = persist().await {
        error!(
            "Failed to persist terminal state of async invocation {} (attempt {}): {}",
            run_id, attempt, err
        );
        tokio::time::sleep(retry_backoff(attempt)).await;
        attempt = attempt.saturating_add(1);
    }
}

#[cfg(feature = "at-least-once")]
fn spawn_async_invocation_attempt(
    dispatcher: &'static Dispatcher,
    is_cold: bool,
    parsed: ParsedInvocationRequest,
    attempt: u32,
) {
    use machine_interface::function_driver::system_driver::recovery_log;

    let run_id = parsed.recorder.run_id();
    recovery_log::activate_async_run_logging(run_id);
    tokio::spawn(async move {
        info!(
            "Async invocation {} dispatch started (attempt {})",
            run_id, attempt
        );
        match dispatch_async_invocation(is_cold, parsed, dispatcher).await {
            Ok((function_output, recorder)) => {
                info!("Async invocation {} dispatch completed", run_id);
                let response_bytes = Arc::new(
                    dandelion_server::DandelionBody::new(function_output, &recorder).into_bytes(),
                );
                #[cfg(not(feature = "exactly-once"))]
                crate::async_invocation::publish_live_result(run_id, response_bytes.clone());
                persist_with_retry(run_id, || {
                    crate::async_invocation::persist_completed(run_id, response_bytes.clone())
                })
                .await;
            }
            Err(err)
                if dandelion_commons::is_system_error(&err.error)
                    && attempt < restart_policy().max_restart_attempts =>
            {
                let delay = retry_backoff(attempt);
                warn!(
                    "Async invocation {} hit a system error (attempt {}), restarting in {:?}: {}",
                    run_id, attempt, delay, err
                );
                recovery_log::clear_recovered_io(run_id);
                tokio::time::sleep(delay).await;
                let next_attempt = attempt.saturating_add(1);
                match restart_invocation(dispatcher, run_id, next_attempt).await {
                    Ok(true) => return,
                    Ok(false) => {}
                    Err(restart_err) => {
                        error!(
                            "Failed to restart async invocation {}: {}",
                            run_id, restart_err
                        );
                        let message = format!("{}", restart_err);
                        persist_with_retry(run_id, || {
                            crate::async_invocation::persist_failed(run_id, message.clone())
                        })
                        .await;
                    }
                }
            }
            Err(err) => {
                warn!("Async invocation {} dispatch failed: {}", run_id, err);
                let message = format!("{}", err);
                persist_with_retry(run_id, || {
                    crate::async_invocation::persist_failed(run_id, message.clone())
                })
                .await;
            }
        }

        // Stop accepting new checkpoint winners before taking the cleanup snapshot.
        recovery_log::deactivate_async_run_logging(run_id).await;
        recovery_log::clear_recovered_io(run_id);
        // Durable checkpoint exports can be released once terminal invocation state is durable.
        release_invocation_io_exports_until_done(run_id).await;
    });
}

#[cfg(feature = "at-least-once")]
async fn restart_invocation(
    dispatcher: &'static Dispatcher,
    run_id: RunId,
    attempt: u32,
) -> DandelionResult<bool> {
    match crate::async_invocation::load_recoverable_invocation(run_id).await? {
        Some(recoverable) => {
            crate::async_invocation::persist_restart(run_id, attempt).await?;
            start_recovered_invocation(dispatcher, recoverable, attempt, true).await?;
            Ok(true)
        }
        None => Ok(false),
    }
}

#[cfg(feature = "at-least-once")]
async fn start_recovered_invocation(
    dispatcher: &'static Dispatcher,
    recoverable: crate::async_invocation::RecoverableInvocation,
    attempt: u32,
    #[cfg_attr(
        not(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once"))),
        allow(unused_variables)
    )]
    after_error: bool,
) -> DandelionResult<()> {
    use machine_interface::function_driver::system_driver::recovery_log;

    let run_id = recoverable.run_id;
    let parsed =
        parse_persisted_async_invocation_request_bytes(recoverable.request_bytes, run_id).await?;
    let recovered_io = recovery_log::load_recoverable_io_completion_records(run_id).await?;
    #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
    let recovered_io = if after_error {
        drop_lost_checkpoints(run_id, recovered_io).await?
    } else {
        recovered_io
    };
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    recovery_log::install_recovered_io_calls(run_id, &recovered_io).await?;
    recovery_log::install_recovered_io_records(run_id, recovered_io)?;
    spawn_async_invocation_attempt(dispatcher, recoverable.is_cold, parsed, attempt);
    Ok(())
}

#[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
async fn drop_lost_checkpoints(
    run_id: RunId,
    records: Vec<machine_interface::function_driver::system_driver::IoCompletionRecord>,
) -> DandelionResult<Vec<machine_interface::function_driver::system_driver::IoCompletionRecord>> {
    use machine_interface::{
        composition::RemoteData,
        function_driver::system_driver::{recovery_log, IoCompletionData},
    };

    let client = get_remote_data_client()?;
    let mut unreachable_nodes = std::collections::HashSet::new();
    let mut kept = Vec::with_capacity(records.len());
    for record in records {
        let mut lost = false;
        for item in record.outputs.iter().flat_map(|output| output.items.iter()) {
            let IoCompletionData::Remote {
                node_id,
                data_id,
                size,
            } = item.location;
            if unreachable_nodes.contains(&node_id) {
                lost = true;
                break;
            }
            match client
                .durable_data_size(RemoteData::durable(node_id, data_id))
                .await
            {
                Ok(Some(stored_size)) if stored_size == size => {}
                Ok(_) => {
                    lost = true;
                    break;
                }
                Err(err) => {
                    warn!(
                        "Could not check checkpoint {} on node {} for invocation {}: {}",
                        data_id, node_id, run_id, err
                    );
                    unreachable_nodes.insert(node_id);
                    lost = true;
                    break;
                }
            }
        }
        if lost {
            warn!(
                "Checkpoint of {} for invocation {} is gone, running it again",
                record.id.io_path, run_id
            );
            recovery_log::invalidate_io_completion_record(&record).await?;
        } else {
            kept.push(record);
        }
    }
    Ok(kept)
}

#[cfg(feature = "at-least-once")]
async fn release_invocation_io_exports(run_id: RunId) -> DandelionResult<()> {
    use machine_interface::function_driver::system_driver::recovery_log;

    if recovery_log::recovery_exports_released(run_id).await? {
        return Ok(());
    }

    let exports = recovery_log::remote_io_exports(run_id).await?;
    let client = get_remote_data_client()?;
    if !exports.is_empty() {
        let cleanup = async {
            for remote_data in exports {
                client.delete_remote_data(remote_data).await?;
            }
            Ok::<(), dandelion_commons::DError>(())
        };

        match tokio::time::timeout(IO_EXPORT_CLEANUP_TIMEOUT, cleanup).await {
            Ok(result) => result?,
            Err(_) => {
                return err_dandelion!(DandelionError::Multinode(
                    MultinodeError::ConnectionFailed(format!(
                        "Timed out releasing durable IO exports for invocation {}",
                        run_id
                    ))
                ));
            }
        }
    }

    #[cfg(feature = "exactly-once")]
    client.clear_io_coordination(run_id).await?;
    recovery_log::mark_recovery_exports_released(run_id).await
}

#[cfg(feature = "at-least-once")]
async fn release_invocation_io_exports_until_done(run_id: RunId) {
    let mut attempt = 0;
    while let Err(err) = release_invocation_io_exports(run_id).await {
        let delay = retry_backoff(attempt);
        warn!(
            "Failed to release durable IO exports for terminal invocation {}, retrying in {:?}: {}",
            run_id, delay, err
        );
        tokio::time::sleep(delay).await;
        attempt = attempt.saturating_add(1);
    }
}

/// Startup sweep for an owner that crashed after persisting a terminal invocation but before
/// releasing the worker-owned IO exports.
#[cfg(feature = "at-least-once")]
pub async fn release_terminal_invocation_exports() -> DandelionResult<()> {
    use machine_interface::function_driver::system_driver::recovery_log;

    for run_id in recovery_log::list_run_log_ids().await? {
        let status = match crate::async_invocation::load_status(run_id).await {
            Ok(status) => status,
            Err(err) => {
                warn!(
                    "Could not load invocation {} during terminal export cleanup: {}",
                    run_id, err
                );
                continue;
            }
        };
        if !matches!(
            status.state,
            AsyncInvocationState::Completed | AsyncInvocationState::Failed
        ) {
            continue;
        }

        if let Err(err) = release_invocation_io_exports(run_id).await {
            warn!(
                "Could not release durable IO exports for terminal invocation {}, retrying: {}",
                run_id, err
            );
            tokio::spawn(release_invocation_io_exports_until_done(run_id));
        }
    }

    Ok(())
}

#[cfg(feature = "at-least-once")]
pub async fn resume_recoverable_invocations(
    dispatcher: &'static Dispatcher,
    recoverable_runs: Vec<crate::async_invocation::RecoverableInvocation>,
) -> DandelionResult<()> {
    for recoverable in recoverable_runs {
        let run_id = recoverable.run_id;
        // The owner crash interrupted the run, so it counts as a restart.
        let attempt = recoverable.restarts.saturating_add(1);
        let resumed = if attempt > restart_policy().max_restart_attempts {
            Err(format!(
                "Async invocation {} was interrupted {} times, giving up",
                run_id, attempt
            ))
        } else {
            info!(
                "Async invocation {} recovery started (attempt {})",
                run_id, attempt
            );
            match crate::async_invocation::persist_restart(run_id, attempt).await {
                Ok(()) => start_recovered_invocation(dispatcher, recoverable, attempt, false).await,
                Err(err) => Err(err),
            }
            .map_err(|err| format!("{}", err))
        };
        if let Err(message) = resumed {
            error!("Failed to resume async invocation {}: {}", run_id, message);
            if let Err(persist_err) =
                crate::async_invocation::persist_failed(run_id, message).await
            {
                error!(
                    "Failed to mark async invocation {} as failed: {}",
                    run_id, persist_err
                );
            } else {
                tokio::spawn(release_invocation_io_exports_until_done(run_id));
            }
        }
    }
    Ok(())
}

//-----------------------
// main service function

async fn service(
    req: Request<Incoming>,
    dispatcher: &'static Dispatcher,
    folder_path: &'static str,
    request_counter: std::sync::Weak<()>,
) -> Result<Response<DandelionBody>, Infallible> {
    let _running_guard = match request_counter.upgrade() {
        Some(guard) => guard,
        None => {
            let mut response = Response::new(DandelionBody::from_vec(
                "Server is shutting down".to_string().into_bytes(),
            ));
            *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
            return Ok::<_, Infallible>(response);
        }
    };

    // handle request
    let path = req.uri().path().to_string();
    let query = req.uri().query().map(str::to_owned);
    let res = match path.as_str() {
        "/register/function" => handle_function_registration(req, dispatcher, folder_path)
            .await
            .map(|body| (StatusCode::OK, body)),
        "/register/composition" => handle_composition_registration(req, dispatcher)
            .await
            .map(|body| (StatusCode::OK, body)),
        // TODO: rename to cold func and hot func, remove matmul, compute, io
        "/cold/matmul"
        | "/cold/matmulstore"
        | "/cold/compute"
        | "/cold/io"
        | "/cold/chain_scaling"
        | "/cold/middleware_app"
        | "/cold/compression_app"
        | "/cold/python_app" => handle_request(true, req, dispatcher)
            .await
            .map(|body| (StatusCode::OK, body)),
        "/hot/matmul"
        | "/hot/matmulstore"
        | "/hot/compute"
        | "/hot/io"
        | "/hot/chain_scaling"
        | "/hot/middleware_app"
        | "/hot/compression_app"
        | "/hot/python_app" => handle_request(false, req, dispatcher)
            .await
            .map(|body| (StatusCode::OK, body)),
        "/async/warm" => handle_async_request(false, req, dispatcher)
            .await
            .map(|body| (StatusCode::ACCEPTED, body)),
        "/async/cold" => handle_async_request(true, req, dispatcher)
            .await
            .map(|body| (StatusCode::ACCEPTED, body)),
        other_uri => {
            if other_uri.starts_with("/internal/function/") {
                handle_function_export(other_uri, dispatcher)
                    .await
                    .map(|body| (StatusCode::OK, body))
            } else {
                #[cfg(feature = "at-least-once")]
                if let Some(invocation_path) = other_uri.strip_prefix("/async/invocation/") {
                    if let Some(run_id) = invocation_path.strip_suffix("/result") {
                        handle_async_result(run_id, async_result_should_wait(query.as_deref()))
                            .await
                    } else {
                        handle_async_status(invocation_path)
                            .await
                            .map(|body| (StatusCode::OK, body))
                    }
                } else {
                    debug!("Received request on {}", other_uri);
                    Ok((
                        StatusCode::OK,
                        DandelionBody::from_vec("Hello, World\n".to_string().into_bytes()),
                    ))
                }
                #[cfg(not(feature = "at-least-once"))]
                {
                    debug!("Received request on {}", other_uri);
                    Ok((
                        StatusCode::OK,
                        DandelionBody::from_vec("Hello, World\n".to_string().into_bytes()),
                    ))
                }
            }
        }
    };

    // create response
    match res {
        Ok((status_code, body)) => {
            let mut response = Response::new(body);
            *response.status_mut() = status_code;
            Ok::<_, Infallible>(response)
        }
        Err(err) => {
            warn!("Failed to serve request: {}", err);
            // for all other requests set response status to something not ok and write the error in the response body
            let mut response = Response::new(DandelionBody::from_vec(
                format!("Failed to serve request: {}", err).into_bytes(),
            ));
            *response.status_mut() = match err.error {
                DandelionError::RequestError(
                    FrontendError::InvalidRequest(_)
                    | FrontendError::StreamEnd
                    | FrontendError::ViolatedSpec
                    | FrontendError::MalformedMessage,
                )
                | DandelionError::FunctionRegistry(
                    FunctionRegistryError::DuplicateInsert(_)
                    | FunctionRegistryError::TypeConflictInsert(_)
                    | FunctionRegistryError::InvalidSystemInsert(_)
                    | FunctionRegistryError::InvalidUserInsert(_)
                    | FunctionRegistryError::UnknownFunction(_)
                    | FunctionRegistryError::BinaryNotFound,
                )
                | DandelionError::Composition(
                    CompositionError::DuplicateIdentifier(_)
                    | CompositionError::UnknownFunction(_)
                    | CompositionError::UndefinedDataSet(_)
                    | CompositionError::InvalidFunctionApplication(_)
                    | CompositionError::DuplicateSetName(_)
                    | CompositionError::InvalidFunctionDeclaration(_),
                ) => StatusCode::BAD_REQUEST,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            Ok::<_, Infallible>(response)
        }
    }
}

pub async fn service_loop(
    dispatcher: &'static Dispatcher,
    folder_path: &'static str,
    port: u16,
    client_shutdown_option: Option<(watch::Sender<bool>, oneshot::Receiver<()>)>,
) {
    // socket to listen to
    let addr: SocketAddr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = TcpListener::bind(addr).await.unwrap();
    println!("Socket ready");
    let running_requests = Arc::new(());

    // signal handlers for gracefull shutdown
    let mut sigterm_stream = tokio::signal::unix::signal(SignalKind::terminate()).unwrap();
    let mut sigint_stream = tokio::signal::unix::signal(SignalKind::interrupt()).unwrap();
    let mut sigquit_stream = tokio::signal::unix::signal(SignalKind::quit()).unwrap();

    loop {
        tokio::select! {
            connection_pair = listener.accept() => {
                let (stream,_) = connection_pair.unwrap();
                let io = hyper_util::rt::TokioIo::new(stream);
                let request_counter = Arc::downgrade(&running_requests);
                tokio::task::spawn(async move {
                    let counter_clone = request_counter.clone();
                    if let Err(err) = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new())
                        .serve_connection_with_upgrades(
                            io,
                            service_fn(|req| service(req, dispatcher, folder_path, counter_clone.clone())),
                        )
                        .await
                    {
                        error!("Request serving failed with error: {:?}", err);
                    }
                });
            }
            _ = sigterm_stream.recv() => break,
            _ = sigint_stream.recv() => break,
            _ = sigquit_stream.recv() => break,
        }
    }

    drop(listener);
    let running_checker = Arc::downgrade(&running_requests);
    drop(running_requests);

    info!("Broke frontend loop, startig graceful shutdown");

    // if there is a remote client, stop receiving work
    if let Some((shutdown_sender, completion_receiver)) = client_shutdown_option {
        shutdown_sender.send_replace(true);
        // await completion, receiving completion implies, that all remote requests have returned and the export registry is empty
        completion_receiver.await.unwrap();
    }
    // remote work has already drained, if there was work submitted to this node directly, wait for that to drain
    loop {
        let remaining_requests = running_checker.strong_count();
        trace!(
            "finished waiting for remote, {} requests remaining from local frontend",
            remaining_requests
        );
        if remaining_requests == 0 {
            break;
        } else {
            // make sure this does not hog a core that would be necessary to make progress on the shutdown.
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(all(test, feature = "at-least-once"))]
mod tests {
    use super::*;

    #[test]
    fn async_result_wait_is_opt_in() {
        assert!(!async_result_should_wait(None));
        assert!(!async_result_should_wait(Some("wait=false")));
        assert!(async_result_should_wait(Some("other=1&wait=true")));
    }
}
