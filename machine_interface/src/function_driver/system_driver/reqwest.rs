use crate::{
    function_driver::{
        functions::{Function, FunctionConfig},
        system_driver::{get_remote_data_client, io_body_domain, IoData, SystemFunction},
        ComputeResource, Driver, EngineWorkQueue, WorkDone, WorkToDo,
    },
    promise::Debt,
    Position,
};
use bytes::Bytes;
use dandelion_commons::{
    dandelion_err, err_dandelion, trace::Timestamp, DandelionError, DandelionResult,
};
use futures::{stream::FuturesUnordered, StreamExt};
use http::{version::Version as HttpVersion, HeaderName, HeaderValue, Method as HttpMethod};
use log::{debug, error, trace, warn};
use memcache::Client as MemcachedClient;
#[cfg(feature = "kvm")]
use memory::context::ContextType;
use memory::{
    context::{bytes::BytesContext, read_only::ReadOnlyContext, ContextTrait, MemoryDomain},
    DataSet, ItemData,
};
use memory::{data::LocalData, Context, DataItem};
use reqwest::{header::HeaderMap, Client as HttpClient, Response};
use std::{
    collections::{btree_map::Entry, BTreeMap},
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    spawn,
    sync::{OwnedSemaphorePermit, Semaphore},
};

/// Attempts for GET and HEAD requests that fail before the whole body is received.
const MAX_HTTP_ATTEMPTS: u32 = 3;
const HTTP_RETRY_DELAY: Duration = Duration::from_millis(10);

trait Request
where
    Self: Sized,
{
    fn from_raw(raw_request: Vec<u8>) -> DandelionResult<Self>;
}

/// Stores requestInformation for http
struct HttpRequest {
    method: HttpMethod,
    uri: String,
    version: HttpVersion,
    headermap: HeaderMap,
    body: Vec<u8>,
}

enum MemcachedMethod {
    Set,
    Get,
}

/// Stores requestInformation for memcached request
struct MemcachedRequest {
    method: MemcachedMethod,
    uri: String,
    memcached_identifier: String,
    body: Vec<u8>,
}

impl Request for HttpRequest {
    fn from_raw(mut raw_request: Vec<u8>) -> DandelionResult<Self> {
        // read first line to get request line
        let request_index = raw_request
            .iter()
            .position(|character| *character == b'\n')
            .unwrap_or(raw_request.len());
        let request_line = match std::str::from_utf8(&raw_request[0..request_index]) {
            Ok(line) => line,
            Err(_) => {
                return err_dandelion!(DandelionError::InvalidSystemFuncArg(String::from(
                    "Request line not utf8",
                )));
            }
        };
        let mut request_iter = request_line.split_ascii_whitespace();

        let method_item = request_iter.next().ok_or_else(|| {
            dandelion_err!(DandelionError::MalformedSystemFuncArg(String::from(
                "No method found",
            )))
        })?;
        let method = HttpMethod::from_bytes(method_item.as_bytes()).map_err(|parsing_err| {
            dandelion_err!(DandelionError::InvalidSystemFuncArg(format!(
                "Invalid HTTP Method: {}",
                parsing_err
            )))
        })?;

        let uri = String::from(request_iter.next().ok_or(dandelion_err!(
            DandelionError::MalformedSystemFuncArg(String::from("No uri in request"))
        ))?);

        let version = match request_iter.next() {
            Some("HTTP/0.9") => HttpVersion::HTTP_09,
            Some("HTTP/1.0") => HttpVersion::HTTP_10,
            Some("HTTP/1.1") => HttpVersion::HTTP_11,
            Some("HTTP/2.0") => HttpVersion::HTTP_2,
            Some("HTTP/3.0") => HttpVersion::HTTP_3,
            Some(version_string) => {
                return err_dandelion!(DandelionError::InvalidSystemFuncArg(format!(
                    "Unkown http version: {}",
                    version_string,
                )))
            }
            None => {
                return err_dandelion!(DandelionError::MalformedSystemFuncArg(String::from(
                    "No http version found",
                )))
            }
        };

        // read new lines until end of header map
        let mut header_index = request_index + 1;
        let mut headermap = HeaderMap::new();
        while header_index < raw_request.len() {
            let header_line = raw_request[header_index..]
                .iter()
                .position(|character| *character == b'\n')
                .map(|header_end| &raw_request[header_index..header_index + header_end])
                .unwrap_or(&raw_request[header_index..]);
            // skip the \n at the index itself
            header_index += header_line.len() + 1;
            // if the header line is empty there are two consequtive new lines which means the headers are finished
            // or the request is at the end which also means there are not more lines to read
            if header_line.is_empty() {
                break;
            }
            let split_index = header_line
                .iter()
                .position(|character| *character == b':')
                .ok_or(dandelion_err!(DandelionError::MalformedSystemFuncArg(
                    String::from("Header line does not contain \':\'",)
                )))?;
            let (key, value) = header_line.split_at(split_index);
            let header_key = HeaderName::from_bytes(key).or(err_dandelion!(
                DandelionError::MalformedSystemFuncArg(String::from("Header key not utf-8"))
            ))?;
            let header_value = HeaderValue::from_bytes(&value[1..]).or(err_dandelion!(
                DandelionError::MalformedSystemFuncArg(String::from(
                    "Header value not utf-8 conformant",
                ))
            ))?;
            match headermap.entry(header_key) {
                http::header::Entry::Occupied(mut occupied) => occupied.append(header_value),
                http::header::Entry::Vacant(vacant) => {
                    vacant.insert(header_value);
                }
            }
        }

        let body = if header_index < raw_request.len() {
            // TODO check if this copies the data (also used in other request types)
            raw_request.drain(..header_index);
            raw_request
        } else {
            vec![]
        };
        trace!("Reqwest body: {:?}", body);

        Ok(HttpRequest {
            method,
            uri,
            version,
            headermap,
            body,
        })
    }
}

impl Request for MemcachedRequest {
    fn from_raw(mut raw_request: Vec<u8>) -> DandelionResult<Self> {
        // read first line to get request line
        let request_index = raw_request
            .iter()
            .position(|character| *character == b'\n')
            .unwrap_or(raw_request.len());
        let request_line = match std::str::from_utf8(&raw_request[0..request_index]) {
            Ok(line) => line,
            Err(_) => {
                return err_dandelion!(DandelionError::InvalidSystemFuncArg(String::from(
                    "Request line not utf8",
                )));
            }
        };
        let mut request_iter = request_line.split_ascii_whitespace();

        let method_item = request_iter.next();
        let method = match method_item {
            Some("MEMCACHED_GET") => MemcachedMethod::Get,
            Some("MEMCACHED_SET") => MemcachedMethod::Set,
            Some(method_string) => {
                return err_dandelion!(DandelionError::InvalidSystemFuncArg(format!(
                    "Unsupported Method: {}",
                    method_string
                )))
            }
            _ => {
                return err_dandelion!(DandelionError::MalformedSystemFuncArg(String::from(
                    "No method found",
                )))
            }
        };

        let uri = String::from(request_iter.next().ok_or(dandelion_err!(
            DandelionError::MalformedSystemFuncArg(String::from("No uri in request"))
        ))?);
        let memcached_identifier = match request_iter.next() {
            Some(identifier) => identifier.to_string(),
            None => {
                return err_dandelion!(DandelionError::MalformedSystemFuncArg(String::from(
                    "No memcached identifier found",
                )))
            }
        };

        let body = if request_index + 1 < raw_request.len() {
            raw_request.drain(..=request_index);
            raw_request
        } else {
            vec![]
        };
        trace!("Reqwest body: {:?}", body);

        Ok(Self {
            method,
            uri,
            memcached_identifier,
            body,
        })
    }
}

fn parse_request<RequestType: Request>(
    position: Position,
    context: Arc<Context>,
) -> DandelionResult<RequestType> {
    let Position { offset, size } = position;
    let mut request_buffer = Vec::with_capacity(size);
    let mut bytes_read = 0;
    while bytes_read < size {
        let chunk = context.get_chunk_ref(offset + bytes_read, size - bytes_read)?;
        request_buffer.extend_from_slice(chunk);
        bytes_read += chunk.len();
    }
    RequestType::from_raw(request_buffer)
}

/// Passes the frames of a body of `length` bytes to `write`, with the offset of each frame.
async fn read_frames(
    response: &mut Response,
    uri: &str,
    length: usize,
    mut write: impl FnMut(usize, &[u8]) -> DandelionResult<()>,
) -> DandelionResult<()> {
    let mut written = 0;
    while let Some(frame) = response.chunk().await.or_else(|err| {
        warn!("Failed to read HTTP body from {}: {}", uri, err);
        err_dandelion!(DandelionError::SystemFuncResponseError)
    })? {
        if written + frame.len() > length {
            warn!("HTTP body from {} is longer than {} bytes", uri, length);
            return err_dandelion!(DandelionError::SystemFuncResponseError);
        }
        write(written, &frame)?;
        written += frame.len();
    }
    if written != length {
        warn!(
            "HTTP body from {} has {} bytes, expected {}",
            uri, written, length
        );
        return err_dandelion!(DandelionError::SystemFuncResponseError);
    }
    Ok(())
}

/// Writes a body of known length into a context from `domain`, frame by frame.
async fn read_body_into_domain(
    response: &mut Response,
    uri: &str,
    length: usize,
    domain: &dyn MemoryDomain,
) -> DandelionResult<Context> {
    let mut context = domain.acquire_context(length)?;
    #[cfg(feature = "kvm")]
    if let ContextType::Kvm(kvm) = &mut context.context {
        kvm.back_with_fresh_pages(length)?;
        let mut pages = std::collections::VecDeque::from(kvm.page_slices_mut(length)?);
        read_frames(response, uri, length, |_, mut frame| {
            while !frame.is_empty() {
                let page = pages.pop_front().expect("Pages should cover the body");
                let copied = usize::min(page.len(), frame.len());
                let (filled, rest) = page.split_at_mut(copied);
                filled.copy_from_slice(&frame[..copied]);
                frame = &frame[copied..];
                if !rest.is_empty() {
                    pages.push_front(rest);
                }
            }
            Ok(())
        })
        .await?;
        return Ok(context);
    }
    read_frames(response, uri, length, |offset, frame| {
        context.write(offset, frame)
    })
    .await?;
    Ok(context)
}

/// Keeps the frames as they arrive and puts them into a `BytesContext`.
async fn read_body_into_bytes_ctx(
    response: &mut Response,
    uri: &str,
    content_length: Option<usize>,
) -> DandelionResult<Context> {
    let mut body_length = 0;
    let mut body = Vec::new();
    while let Some(frame) = response.chunk().await.or_else(|err| {
        warn!("Failed to read HTTP body from {}: {}", uri, err);
        err_dandelion!(DandelionError::SystemFuncResponseError)
    })? {
        body_length += frame.len();
        body.push(frame);
    }
    if let Some(length) = content_length.filter(|&length| length != body_length) {
        warn!(
            "HTTP body from {} has {} bytes, expected {}",
            uri, body_length, length
        );
        return err_dandelion!(DandelionError::SystemFuncResponseError);
    }
    Ok(BytesContext::create_context(body, body_length))
}

pub(crate) async fn http_request(
    client: &HttpClient,
    position: Position,
    context: Arc<Context>,
    body_domain: Option<&dyn MemoryDomain>,
) -> DandelionResult<Vec<Arc<Context>>> {
    let HttpRequest {
        method,
        uri,
        version,
        headermap,
        body,
    } = parse_request(position, context)?;

    let request_builder = client.request(method, &uri);

    let request = match request_builder
        .headers(headermap)
        .version(version)
        .body(body)
        .build()
    {
        Ok(req) => req,
        Err(http_error) => {
            error!("URI: {}", uri);
            return err_dandelion!(DandelionError::MalformedSystemFuncArg(format!(
                "{:?}",
                http_error
            )));
        }
    };

    let idempotent = matches!(*request.method(), HttpMethod::GET | HttpMethod::HEAD);
    let mut attempt = 1;
    loop {
        let attempt_request = request
            .try_clone()
            .expect("Requests with a byte body can be cloned");
        match receive_response(client, attempt_request, &uri, body_domain).await {
            Err(err)
                if idempotent
                    && attempt < MAX_HTTP_ATTEMPTS
                    && matches!(err.error, DandelionError::SystemFuncResponseError) =>
            {
                warn!(
                    "Retrying HTTP request to {} after attempt {} failed",
                    uri, attempt
                );
                tokio::time::sleep(HTTP_RETRY_DELAY * attempt).await;
                attempt += 1;
            }
            result => return result,
        }
    }
}

async fn receive_response(
    client: &HttpClient,
    request: reqwest::Request,
    uri: &str,
    body_domain: Option<&dyn MemoryDomain>,
) -> DandelionResult<Vec<Arc<Context>>> {
    let mut response = match client.execute(request).await {
        Ok(resp) => resp,
        Err(response_error) => {
            warn!("HTTP request to {} failed: {:?}", uri, response_error);
            return err_dandelion!(DandelionError::SystemFuncResponseError);
        }
    };

    // write the status line
    let mut preamble = format!(
        "{:?} {} {}\n",
        response.version(),
        response.status().as_str(),
        response.status().canonical_reason().unwrap_or("")
    );

    // read the content length in the header
    let content_length = response
        .headers()
        .get("content-length")
        .and_then(|value| value.to_str().ok())
        .and_then(|len_str| len_str.parse::<usize>().ok());

    for (key, value) in response.headers() {
        preamble.push_str(&format!("{}:{}\n", key, value.to_str().unwrap()));
    }

    let body_context = match (content_length, body_domain) {
        (Some(length), Some(domain)) => {
            read_body_into_domain(&mut response, uri, length, domain).await?
        }
        _ => read_body_into_bytes_ctx(&mut response, uri, content_length).await?,
    };

    let header_context = Arc::new(ReadOnlyContext::from_boxed(
        preamble.into_bytes().into_boxed_slice(),
    )?);

    Ok(vec![header_context, Arc::new(body_context)])
}

async fn memcached_request(
    position: Position,
    context: Arc<Context>,
) -> DandelionResult<Vec<Arc<Context>>> {
    let MemcachedRequest {
        method,
        uri,
        memcached_identifier,
        body,
    } = parse_request(position, context)?;

    // For simplicity, we use the same Methods as http.
    // Memcached Basic Text Protocol could have following methods:
    // Set, add (set if not present), replace (set if present), append, prepend, cas
    // Get, gets (get with cas ), delete, incr/decr

    let ip = format!("memcache://{}", uri.clone());
    let memcached_client = match MemcachedClient::connect(ip) {
        Ok(client) => client,
        Err(_) => return err_dandelion!(DandelionError::MemcachedError),
    };

    // Preamble is SUCCESS for success. For non successfull functions, error message will be stored there
    // Default item size limit is 1MB. If item is larger, we ignore it
    let (preamble, response_body) = match method {
        MemcachedMethod::Set => {
            // Assemble value to set
            // TODO Make timeout a parameter

            let result = tokio::task::spawn_blocking(move || {
                memcached_client.set(&memcached_identifier, &*body, 3600)
            })
            .await;

            match result {
                Ok(Ok(_)) => (String::from("SUCCESS"), Bytes::from(vec![0u8])),
                Ok(Err(e)) => {
                    // TODO: Use better error
                    warn!("Memcached_request set failed with: {:?}", e);
                    return err_dandelion!(DandelionError::MemcachedError);
                }
                Err(e) => {
                    debug!("Failed to start Memcached_request task with: {:?}", e);
                    return err_dandelion!(DandelionError::MemcachedError);
                }
            }
        }
        MemcachedMethod::Get => {
            // Result<Option<Vec<u8>>, tokio_memcached::Error>
            let debug_identifier = memcached_identifier.clone();
            let result = tokio::task::spawn_blocking(move || {
                memcached_client.get::<Vec<u8>>(&memcached_identifier)
            })
            .await;

            match result {
                Ok(Ok(Some(response))) => (String::from("SUCCESS"), Bytes::from(response)),
                Ok(Ok(None)) => {
                    debug!("Key {} did not exist on memcached server", debug_identifier);
                    (String::from("ABSENT"), Bytes::from(vec![0u8]))
                }
                Ok(Err(e)) => {
                    debug!("Memcached_request get failed with: {:?}", e);
                    return err_dandelion!(DandelionError::MemcachedError);
                }
                Err(e) => {
                    debug!("Failed to start Memcached_request task with: {:?}", e);
                    return err_dandelion!(DandelionError::MemcachedError);
                }
            }
        }
    };

    let body_length = response_body.len();

    let header_context = Arc::new(ReadOnlyContext::from_boxed(
        preamble.into_bytes().into_boxed_slice(),
    )?);

    let body_context = Arc::new(BytesContext::create_context(
        vec![response_body],
        body_length,
    ));

    Ok(vec![header_context, body_context])
}

pub(crate) async fn resolve_io_item(
    io_data: &IoData,
    client: &HttpClient,
) -> DandelionResult<LocalData> {
    let set_idx = io_data.set_index;
    let init_io = io_data.clone();

    let outputs = io_data
        .resolved
        .get_or_init(|| async move {
            let input = match io_data.original_data.as_ref() {
                ItemData::Local(local) => local.clone(),
                ItemData::Io(io) => Box::pin(resolve_io_item(io, client)).await?,
                ItemData::Remote(remote) => {
                    let client = get_remote_data_client()?;
                    let (ctx, pos) = client.resolve_remote_data((remote).clone()).await?;
                    LocalData { ctx, pos }
                }
            };
            match init_io.function {
                SystemFunction::HTTP => {
                    let body_domain = io_body_domain().map(|domain| domain.as_ref().as_ref());
                    http_request(client, input.pos, input.ctx, body_domain).await
                }
                SystemFunction::MEMCACHED => memcached_request(input.pos, input.ctx).await,
            }
        })
        .await;

    let context = match outputs {
        Ok(contexts) => contexts[set_idx].clone(),
        Err(err) => return Err(err.clone()),
    };
    let size = context.size();
    Ok(LocalData {
        ctx: context,
        pos: Position { offset: 0, size },
    })
}

async fn resolve_all_sets(
    client: HttpClient,
    input_sets: Vec<DataSet>,
    semaphore: Arc<Semaphore>,
    ticket: OwnedSemaphorePermit,
    // TODO: this these functions should all return local sets, reintroduce local sets
    result_sender: impl FnOnce(DandelionResult<Vec<Arc<Vec<DataItem>>>>) + 'static + Send,
) {
    // drop ticket so at least one will be available for the new tasks we spawn
    drop(ticket);

    let input_set_number = input_sets.len();
    let mut sets_vec = Vec::with_capacity(input_set_number);
    let mut io_futures = FuturesUnordered::new();
    let mut remote_futures = FuturesUnordered::new();

    // collect items that need to be fetched from one node
    let mut fetching_nodes = BTreeMap::new();

    for (set_index, set) in input_sets.into_iter().enumerate() {
        let mut new_items = Vec::with_capacity(set.len());
        for item in set.into_iter() {
            match &item.data {
                ItemData::Local(_) => {
                    // a not entirely local set, directly push the items that are already local
                    new_items.push(item.clone());
                }
                ItemData::Io(_) => {
                    let permit = semaphore.clone().acquire_owned().await.unwrap();
                    let item_clone = item.clone();
                    // TODO: consider issues if we move to a single file wide client with an Init once.
                    let client_clone = client.clone();
                    io_futures.push(spawn(async move {
                        let io_data = if let ItemData::Io(ref io_data) = item_clone.data {
                            io_data
                        } else {
                            unreachable!()
                        };
                        let resolved = resolve_io_item(io_data, &client_clone).await?;
                        let new_item =
                            DataItem::new_local(item_clone.ident.clone(), item_clone.key, resolved);
                        drop(permit);
                        Ok((set_index, new_item))
                    }));
                }
                ItemData::Remote(remote_data) => {
                    let node_id = remote_data.node_id;
                    match fetching_nodes.entry(node_id) {
                        Entry::Vacant(vacant) => {
                            vacant.insert(vec![(set_index, item.clone())]);
                        }
                        Entry::Occupied(mut occupied) => {
                            occupied.get_mut().push((set_index, item.clone()));
                        }
                    };
                }
            }
        }
        sets_vec.push(new_items);
    }

    // perform grouped fetching for all data from each node
    for remote_items in fetching_nodes.into_values() {
        let permit = semaphore.clone().acquire_owned().await.unwrap();
        remote_futures.push(spawn(async move {
            let client = crate::function_driver::system_driver::get_remote_data_client()?;
            let new_items = client.resolve_multiple_data(&remote_items).await?;
            drop(permit);
            Ok(new_items)
        }));
    }

    // reaquire the ticket for the resolution task
    let ticket = semaphore.acquire_owned().await.unwrap();

    spawn(async move {
        while let Some(item_result) = io_futures.next().await {
            let item_tuple = item_result.unwrap();
            match item_tuple {
                Ok((set_index, item)) => sets_vec[set_index].push(item),
                Err(err) => {
                    result_sender(Err(err));
                    return;
                }
            }
        }

        while let Some(item_results) = remote_futures.next().await {
            let item_vec = item_results.unwrap();
            match item_vec {
                Err(err) => {
                    result_sender(Err(err));
                    return;
                }
                Ok(items) => {
                    for (set_index, item) in items {
                        sets_vec[set_index].push(item);
                    }
                }
            }
        }

        result_sender(Ok(sets_vec.into_iter().map(Arc::new).collect()));
        drop(ticket);
    });
}

/// Number of concurrent requests a single IO core should be handling
pub const DEFAULT_CONCURRENCY_LIMIT: usize = 15;
pub static CONCURRENCY_LIMIT: OnceLock<usize> = OnceLock::new();

async fn engine_loop(queue: impl EngineWorkQueue + Clone + Send + 'static) -> Debt {
    log::debug!("Reqwest engine Init");
    // use rustls-tls to remove zero-filling hyper's whole read buffer before every TLS read
    let http_client = HttpClient::builder()
        .tls_backend_rustls()
        .build()
        .expect("Should be able to build the HTTP client");

    let concurrency_limit = CONCURRENCY_LIMIT.get_or_init(|| DEFAULT_CONCURRENCY_LIMIT);
    let semaphore = Arc::new(Semaphore::new(*concurrency_limit));
    // let worker_lock = Arc::new(RwLock::new(()));

    loop {
        let ticket = semaphore.clone().acquire_owned().await.unwrap();
        debug!("IO engine loop has ticket");
        let (args, debt, id_option) = queue.get_io_engine_args().await;
        debug!("IO engine loop has work");
        match args {
            WorkToDo::FunctionArguments {
                function_id,
                function_alternatives,
                input_sets,
                metadata,
                caching, // ignoreing caching for system functions
                recorder,
            } => {
                let client_clone = http_client.clone();
                let queue_clone = queue.clone();
                debug!("Resolving references for call to {}", function_id);
                recorder.set_timestamp_now(Timestamp::FetchStart);
                let composition_id = id_option.unwrap();

                resolve_all_sets(
                    client_clone,
                    input_sets,
                    semaphore.clone(),
                    ticket,
                    move |sets_result| {
                        recorder.set_timestamp_now(Timestamp::FetchEnd);
                        match sets_result {
                            // FIXME: this leaks the queue's `fetching_in_progress` count, since
                            // that is only decremented in `requeu_engine_args`. Repeated fetch
                            // failures permanently inflate the count and can starve the io queue
                            // of taking any more prefetch work.
                            Err(err) => debt.fulfill(Err(err)),
                            Ok(sets) => {
                                let input_sets =
                                    sets.into_iter().map(DataSet::from_items).collect();
                                queue_clone.reenqueue_engine_args(
                                    WorkToDo::FunctionArguments {
                                        function_id,
                                        function_alternatives,
                                        input_sets,
                                        metadata,
                                        caching,
                                        recorder,
                                    },
                                    debt,
                                    composition_id,
                                )
                            }
                        };
                    },
                )
                .await;
            }
            WorkToDo::SetsToResolve { input_sets } => {
                let client_clone = http_client.clone();
                resolve_all_sets(
                    client_clone,
                    input_sets,
                    semaphore.clone(),
                    ticket,
                    |sets_result| {
                        match sets_result {
                            Ok(sets) => debt.fulfill(Ok(WorkDone::DataItems(sets))),
                            Err(err) => debt.fulfill(Err(err)),
                        };
                    },
                )
                .await;
            }
            WorkToDo::RemoteToDelete { node_id, data_id } => {
                tokio::spawn(async move {
                    match crate::function_driver::system_driver::get_remote_data_client() {
                        Ok(client) => {
                            let result = client
                                .delete_remote_data(node_id, vec![data_id])
                                .await
                                .map(|_| WorkDone::RemoteDeleted);
                            debt.fulfill(result);
                        }
                        Err(err) => {
                            debt.fulfill(Err(err));
                        }
                    };
                    drop(ticket);
                });
            }
            WorkToDo::Shutdown(_) => {
                // TODO: if we still want this, get the current index from affinity.
                // Then block on the correct blocker
                unimplemented!("Shutdown for IO cores currently not implemented");
            }
        }
    }
}

pub struct ReqwestDriver {}

impl Driver for ReqwestDriver {
    fn start_engine(
        &self,
        resource: ComputeResource,
        queue: impl EngineWorkQueue + Clone + Send + 'static,
    ) -> DandelionResult<()> {
        debug!("Starting hyper engine, by unblocking core on async runtime");
        let core_id = match resource {
            ComputeResource::CPU(core) => core,
            _ => return err_dandelion!(DandelionError::EngineResourceError),
        };
        let global_runtime = &crate::async_runtime::GLOBAL_RUNTIME;
        debug!("have global runtime reference");
        global_runtime.spawn(engine_loop(queue));
        debug!("spawned task on global runtiome");
        global_runtime.add_core(core_id.into());
        debug!("sent wake up to core {}", core_id);
        Ok(())
    }

    fn parse_function(
        &self,
        function_path: String,
        static_domain: &dyn memory::context::MemoryDomain,
    ) -> DandelionResult<Function> {
        if !function_path.is_empty() {
            return err_dandelion!(DandelionError::CalledSystemFuncParser);
        }
        Ok(Function {
            requirements: crate::DataRequirementList {
                input_requirements: vec![],
                static_requirements: vec![],
            },
            context: Arc::new(static_domain.acquire_context(0)?),
            config: FunctionConfig::SysConfig(SystemFunction::HTTP),
        })
    }
}
