use dandelion_commons::{dandelion_err, DandelionError, DandelionResult, MultinodeError};
use log::{debug, trace, warn};
use machine_interface::function_driver::system_driver::{io_body_domain, RemoteDataClient};
#[cfg(feature = "kvm")]
use memory::context::ContextType;
use memory::{
    context::{bytes::BytesContext, ContextTrait, MIN_REMAP_ALIGNMENT},
    Context, DataItem, ItemData, LocalData, Position, RemoteData,
};
use prost::bytes;
use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    io::{IoSlice, IoSliceMut},
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    signal::unix::SignalKind,
    sync::{Notify, Semaphore},
};

macro_rules! connection_error {
    ($err: expr) => {
        dandelion_err!(DandelionError::Multinode(MultinodeError::ConnectionFailed(
            $err.to_string()
        )))
    };
}

macro_rules! request_error {
    ($err: expr) => {
        dandelion_err!(DandelionError::Multinode(MultinodeError::RequestFailed(
            $err.to_string()
        )))
    };
}

// Wire format, little endian, several requests one after the other per connection.
// Request: `MAGIC | op u8 | count u32 | count entries`, where a `GET` entry is
// `data_id u64 | offset u64 | length u64` (a byte range of an item) and a `DELETE` entry is
// `data_id u64`. Response: `STATUS_OK` followed by the requested ranges back to back, or
// `STATUS_ERROR | length u32 | message`.
const MAGIC: u8 = 0xDA;
const OP_GET: u8 = 1;
const OP_DELETE: u8 = 2;
const STATUS_OK: u8 = 0;
const STATUS_ERROR: u8 = 1;
const HEADER_SIZE: usize = 6;
const GET_ENTRY_SIZE: usize = 24;
const DELETE_ENTRY_SIZE: usize = 8;
const MAX_REQUEST_ENTRIES: usize = 1 << 20;
/// Most buffers per vectored read or write (`IOV_MAX`).
const MAX_IOVECS: usize = 1024;
const MAX_IDLE_CONNECTIONS: usize = 256;

#[derive(Clone)]
struct ExportedData {
    context: Arc<Context>,
    position: Position,
}

// TODO: use composition hashid and item index to uniquely identify data to avoid
// storing multiple copies of the same data if it is used in multiple places.
// TODO: this is not optimized for concurrent access, we might want to shard the registry
// or use a more concurrent data structure to serve remote data requests in parallel
struct ExportRegistryInner {
    next_data_id: u64,
    data: BTreeMap<u64, ExportedData>,
}

#[derive(Clone)]
pub struct ExportRegistry {
    node_id: u64,
    empty_notifier: Arc<Notify>,
    inner: Arc<Mutex<ExportRegistryInner>>,
}

impl ExportRegistry {
    pub fn new(node_id: u64) -> Self {
        Self {
            node_id,
            empty_notifier: Arc::new(Notify::new()),
            inner: Arc::new(Mutex::new(ExportRegistryInner {
                next_data_id: 0,
                data: BTreeMap::new(),
            })),
        }
    }

    pub fn get_node_id(&self) -> u64 {
        self.node_id
    }

    pub fn insert_function(
        &self,
        local_data: LocalData,
        delete_sender: Option<tokio::sync::mpsc::UnboundedSender<(u64, u64)>>,
    ) -> RemoteData {
        let LocalData { ctx, pos } = local_data;
        let mut inner = self.inner.lock().unwrap();
        let data_id = inner.next_data_id;
        inner.next_data_id += 1;
        inner.data.insert(
            data_id,
            ExportedData {
                context: ctx,
                position: pos,
            },
        );
        if let Some(delete_sender) = delete_sender {
            RemoteData::delete_on_drop(self.node_id, data_id, pos.size, delete_sender)
        } else {
            RemoteData::new(self.node_id, data_id, pos.size)
        }
    }

    fn get_exported_data(&self, data_id: u64) -> DandelionResult<ExportedData> {
        debug!(
            "Fetching exported data: node_id={}, data_id={}",
            self.node_id, data_id
        );

        let inner = self.inner.lock().unwrap();
        match inner.data.get(&data_id) {
            Some(exported_data) => Ok(exported_data.clone()),
            None => Err(request_error!(format!(
                "Unknown remote data id {}",
                data_id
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
            match inner.data.get(&data_id) {
                Some(context) => result_data.push_back(context.clone()),
                None => {
                    return Err(request_error!(format!(
                        "Unknown remote data id {}",
                        data_id
                    )));
                }
            };
        }

        Ok(result_data)
    }

    pub fn delete_multiple_data(
        &self,
        data_ids: impl IntoIterator<Item = u64>,
    ) -> DandelionResult<()> {
        let mut result = Ok(());
        let mut inner = self.inner.lock().unwrap();
        for data_id in data_ids {
            if inner.data.remove(&data_id).is_none() {
                result = Err(request_error!(format!(
                    "Unknown remote data id {}",
                    data_id
                )));
            }
        }
        if inner.data.is_empty() {
            self.empty_notifier.notify_waiters();
        }
        result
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
        Ok(inner.data.remove(&data_id).is_some())
    }

    /// Drops all exported data. Used when the connection to the node that manages these
    /// contexts is lost, so the worker does not hold on to contexts that will never be
    /// fetched or explicitly deleted anymore.
    /// NOTE: We currently assume a centralized scheduler that owns the data. If this assumption
    ///       changes we need to update this function to consider to which master owns the data.
    pub fn clear_exported_data(&self) {
        let mut inner = self.inner.lock().unwrap();
        let cleared = inner.data.len();
        inner.data.clear();
        if cleared > 0 {
            debug!("Cleared {} exported data contexts", cleared);
        }
        self.empty_notifier.notify_waiters();
    }

    pub fn fetch_context(&self, data_id: u64) -> DandelionResult<(Arc<Context>, Position)> {
        let exported_data = self.get_exported_data(data_id)?;
        Ok((exported_data.context, exported_data.position))
    }

    /// A future that completes the next time the export registry has no items in it.
    pub async fn empty(&self) {
        // First take the notified, so we cannot miss any wakeups between release of the mutex and awaiting.
        let notified = self.empty_notifier.notified();
        // Check first if already empty, only need to wait if not.
        if self.inner.lock().unwrap().data.is_empty() {
            return;
        };
        notified.await;
    }
}

fn request_header(op: u8, count: usize, entry_size: usize) -> Vec<u8> {
    let mut request = Vec::with_capacity(HEADER_SIZE + count * entry_size);
    request.push(MAGIC);
    request.push(op);
    request.extend((count as u32).to_le_bytes());
    request
}

/// Splits the first `size` bytes off the front of `slices`.
fn take_bytes<'a>(slices: &mut VecDeque<&'a mut [u8]>, mut size: usize) -> Vec<&'a mut [u8]> {
    let mut taken = Vec::new();
    while size > 0 {
        let slice = slices
            .pop_front()
            .expect("Should cover the requested bytes");
        if slice.len() > size {
            let (front, back) = slice.split_at_mut(size);
            slices.push_front(back);
            taken.push(front);
            break;
        }
        size -= slice.len();
        taken.push(slice);
    }
    taken
}

async fn read_exact_vectored(stream: &TcpStream, buffers: Vec<&mut [u8]>) -> std::io::Result<()> {
    let mut io_slices: Vec<IoSliceMut> = buffers
        .into_iter()
        .filter(|buffer| !buffer.is_empty())
        .map(IoSliceMut::new)
        .collect();
    let mut remaining = &mut io_slices[..];
    while !remaining.is_empty() {
        stream.readable().await?;
        let batch = usize::min(MAX_IOVECS, remaining.len());
        match stream.try_read_vectored(&mut remaining[..batch]) {
            Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => IoSliceMut::advance_slices(&mut remaining, read),
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => (),
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

async fn write_all_vectored(stream: &mut TcpStream, buffers: &[&[u8]]) -> std::io::Result<()> {
    for batch in buffers.chunks(MAX_IOVECS) {
        let mut io_slices: Vec<IoSlice> = batch.iter().map(|buffer| IoSlice::new(buffer)).collect();
        let mut remaining = &mut io_slices[..];
        while !remaining.is_empty() {
            match stream.write_vectored(remaining).await? {
                0 => return Err(std::io::ErrorKind::WriteZero.into()),
                written => IoSlice::advance_slices(&mut remaining, written),
            }
        }
    }
    Ok(())
}

/// A byte range of an exported item.
struct ItemRange {
    data_id: u64,
    offset: usize,
    length: usize,
}

/// Memory that fetched items are received into.
enum FetchBuffer {
    /// Fresh pages of a kvm context from the io body domain.
    #[cfg(feature = "kvm")]
    Pages(Box<memory::context::kvm::KvmContext>),
    /// Heap memory, copied into the context from the io body domain if there is one.
    Heap(Vec<u8>, Option<Context>),
}

impl FetchBuffer {
    fn new(size: usize) -> DandelionResult<Self> {
        let Some(domain) = io_body_domain() else {
            return Ok(Self::Heap(vec![0; size], None));
        };
        match domain.acquire_context(size)?.context {
            #[cfg(feature = "kvm")]
            ContextType::Kvm(mut kvm) => {
                kvm.back_with_fresh_pages(size)?;
                Ok(Self::Pages(kvm))
            }
            other => Ok(Self::Heap(vec![0; size], Some(Context::new(other, size)))),
        }
    }

    /// Returns the destination of each item, with the gaps between the items zeroed.
    fn item_slices(&mut self, positions: &[Position]) -> DandelionResult<Vec<&mut [u8]>> {
        let size = positions.last().map_or(0, |last| last.offset + last.size);
        let mut slices: VecDeque<&mut [u8]> = match self {
            #[cfg(feature = "kvm")]
            Self::Pages(kvm) => kvm.page_slices_mut(size)?.into(),
            Self::Heap(heap, _) => VecDeque::from([&mut heap[..size]]),
        };
        let mut item_slices = Vec::new();
        let mut end = 0;
        for position in positions {
            for gap in take_bytes(&mut slices, position.offset - end) {
                gap.fill(0);
            }
            item_slices.extend(take_bytes(&mut slices, position.size));
            end = position.offset + position.size;
        }
        Ok(item_slices)
    }

    fn into_context(self, size: usize) -> DandelionResult<Context> {
        match self {
            #[cfg(feature = "kvm")]
            Self::Pages(kvm) => Ok(Context::new(ContextType::Kvm(kvm), size)),
            Self::Heap(heap, Some(mut context)) => {
                context.write(0, &heap)?;
                Ok(context)
            }
            Self::Heap(heap, None) => Ok(BytesContext::create_context(
                vec![bytes::Bytes::from(heap)],
                size,
            )),
        }
    }
}

/// Sends a request and returns the status byte of the response.
async fn send_request(stream: &mut TcpStream, request: &[u8]) -> std::io::Result<u8> {
    stream.write_all(request).await?;
    stream.read_u8().await
}

async fn read_error_message(stream: &mut TcpStream) -> std::io::Result<String> {
    let mut message = vec![0u8; stream.read_u32_le().await? as usize];
    stream.read_exact(&mut message).await?;
    Ok(String::from_utf8_lossy(&message).into_owned())
}

pub struct TcpRemoteDataClient {
    addresses: BTreeMap<u64, String>,
    local_registry: ExportRegistry,
    idle_connections: Mutex<BTreeMap<u64, Vec<TcpStream>>>,
}

impl TcpRemoteDataClient {
    pub fn new(data_server_urls: BTreeMap<u64, String>, local_registry: ExportRegistry) -> Self {
        let addresses = data_server_urls
            .into_iter()
            .map(|(node_id, url)| (node_id, crate::config::tcp_address(&url)))
            .collect();
        Self {
            addresses,
            local_registry,
            idle_connections: Mutex::new(BTreeMap::new()),
        }
    }

    async fn connect(&self, node_id: u64) -> DandelionResult<TcpStream> {
        let address = self.addresses.get(&node_id).ok_or_else(|| {
            dandelion_err!(DandelionError::Multinode(MultinodeError::ConfigError(
                format!("No data server configured for node {}", node_id)
            )))
        })?;
        let stream = TcpStream::connect(address)
            .await
            .map_err(|err| connection_error!(err))?;
        stream
            .set_nodelay(true)
            .map_err(|err| connection_error!(err))?;
        Ok(stream)
    }

    fn take_idle(&self, node_id: u64) -> Option<TcpStream> {
        self.idle_connections
            .lock()
            .unwrap()
            .get_mut(&node_id)
            .and_then(Vec::pop)
    }

    fn return_idle(&self, node_id: u64, stream: TcpStream) {
        let mut idle_connections = self.idle_connections.lock().unwrap();
        let idle = idle_connections.entry(node_id).or_default();
        if idle.len() < MAX_IDLE_CONNECTIONS {
            idle.push(stream);
        }
    }

    /// Sends `request` to `node_id` and receives the response data into `destination`.
    async fn request(
        &self,
        node_id: u64,
        request: &[u8],
        destination: Vec<&mut [u8]>,
    ) -> DandelionResult<()> {
        let mut idle = self.take_idle(node_id);
        let (mut stream, status) = loop {
            let reused = idle.is_some();
            let mut stream = match idle.take() {
                Some(stream) => stream,
                None => self.connect(node_id).await?,
            };
            match send_request(&mut stream, request).await {
                Ok(status) => break (stream, status),
                // the remote may have closed an idle connection, nothing was received yet
                Err(err) if reused => debug!("Idle data connection failed, reconnecting: {}", err),
                Err(err) => return Err(connection_error!(err)),
            }
        };
        match status {
            STATUS_OK => read_exact_vectored(&stream, destination)
                .await
                .map_err(|err| connection_error!(err))?,
            STATUS_ERROR => {
                let message = read_error_message(&mut stream)
                    .await
                    .map_err(|err| connection_error!(err))?;
                self.return_idle(node_id, stream);
                return Err(request_error!(message));
            }
            status => return Err(connection_error!(format!("Unknown status {}", status))),
        }
        self.return_idle(node_id, stream);
        Ok(())
    }

    async fn fetch_ranges(
        &self,
        node_id: u64,
        ranges: &[ItemRange],
        destination: Vec<&mut [u8]>,
    ) -> DandelionResult<()> {
        let mut request = request_header(OP_GET, ranges.len(), GET_ENTRY_SIZE);
        for range in ranges {
            request.extend(range.data_id.to_le_bytes());
            request.extend((range.offset as u64).to_le_bytes());
            request.extend((range.length as u64).to_le_bytes());
        }
        self.request(node_id, &request, destination).await
    }

    /// Fetches items into one context, each at an offset that can be remapped.
    async fn fetch_items(
        &self,
        node_id: u64,
        items: &[&RemoteData],
    ) -> DandelionResult<(Arc<Context>, Vec<Position>)> {
        let mut positions = Vec::with_capacity(items.len());
        let mut total_size = 0usize;
        for item in items {
            let offset = total_size.next_multiple_of(MIN_REMAP_ALIGNMENT);
            positions.push(Position {
                offset,
                size: item.size,
            });
            total_size = offset + item.size;
        }
        let ranges: Vec<ItemRange> = items
            .iter()
            .map(|item| ItemRange {
                data_id: item.data_id,
                offset: 0,
                length: item.size,
            })
            .collect();

        let mut buffer = FetchBuffer::new(total_size)?;
        let destination = buffer.item_slices(&positions)?;
        self.fetch_ranges(node_id, &ranges, destination).await?;
        Ok((Arc::new(buffer.into_context(total_size)?), positions))
    }
}

impl RemoteDataClient for TcpRemoteDataClient {
    fn resolve_remote_data(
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
                return self.local_registry.fetch_context(data.data_id);
            }
            let (context, positions) = self.fetch_items(data.node_id, &[&data]).await?;
            trace!("Finished resolving remote data");
            // make sure data is only dropped once we have resolved it
            drop(data);
            Ok((context, positions[0]))
        })
    }

    fn resolve_multiple_data<'meta>(
        &'meta self,
        metadata: &'meta [(usize, DataItem)],
    ) -> Pin<Box<dyn Future<Output = DandelionResult<Vec<(usize, DataItem)>>> + Send + 'meta>> {
        Box::pin(async move {
            // collect all remote references, all of them are expected to be on the same node
            let remote_items: Vec<&RemoteData> = metadata
                .iter()
                .map(|(_, item)| match &item.data {
                    ItemData::Remote(remote_data) => remote_data,
                    _ => panic!("Can only resolve remote data items"),
                })
                .collect();
            let node_id = remote_items[0].node_id;
            debug_assert!(remote_items
                .iter()
                .all(|remote_data| remote_data.node_id == node_id));

            // local items are referenced in place, exported contexts are never modified
            if node_id == self.local_registry.node_id {
                let ids = remote_items.iter().map(|item| item.data_id).collect();
                let exports = self.local_registry.get_multiple_data(ids)?;
                let resolved_items = metadata
                    .iter()
                    .zip(exports)
                    .map(|((set_index, item), export)| {
                        let local = LocalData {
                            ctx: export.context,
                            pos: export.position,
                        };
                        (
                            *set_index,
                            DataItem::new_local(item.ident.clone(), item.key, local),
                        )
                    })
                    .collect();
                return Ok(resolved_items);
            }

            let (context, positions) = self.fetch_items(node_id, &remote_items).await?;
            trace!("Finished resolving remote data");
            // the remote items are borrowed from the caller, which drops them only after the
            // data has been resolved
            drop(remote_items);

            let resolved_items = metadata
                .iter()
                .zip(positions)
                .map(|((set_index, item), pos)| {
                    let local = LocalData {
                        ctx: context.clone(),
                        pos,
                    };
                    (
                        *set_index,
                        DataItem::new_local(item.ident.clone(), item.key, local),
                    )
                })
                .collect();
            Ok(resolved_items)
        })
    }

    fn delete_remote_data(
        &self,
        node_id: u64,
        data_ids: Vec<u64>,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<()>> + Send + '_>> {
        trace!(
            "Deleting remote data: node_id={}, data_ids={:?}",
            node_id,
            data_ids
        );
        Box::pin(async move {
            if node_id == self.local_registry.node_id {
                return self.local_registry.delete_multiple_data(data_ids);
            }
            let mut result = Ok(());
            for batch in data_ids.chunks(MAX_REQUEST_ENTRIES) {
                let mut request = request_header(OP_DELETE, batch.len(), DELETE_ENTRY_SIZE);
                for data_id in batch {
                    request.extend(data_id.to_le_bytes());
                }
                if let Err(err) = self.request(node_id, &request, Vec::new()).await {
                    result = Err(err);
                }
            }
            result
        })
    }
}

/// Collects the memory of the requested ranges, merging chunks that are adjacent in memory.
fn response_buffers<'a>(
    ranges: &[ItemRange],
    exports: &'a VecDeque<ExportedData>,
) -> DandelionResult<Vec<&'a [u8]>> {
    let mut buffers: Vec<&[u8]> = vec![&[STATUS_OK]];
    for (range, export) in ranges.iter().zip(exports) {
        if range.offset.saturating_add(range.length) > export.position.size {
            return Err(request_error!(format!(
                "Range {}+{} out of bounds for data id {} of size {}",
                range.offset, range.length, range.data_id, export.position.size
            )));
        }
        let mut done = 0;
        while done < range.length {
            let chunk = export.context.get_chunk_ref(
                export.position.offset + range.offset + done,
                range.length - done,
            )?;
            done += chunk.len();
            let mergeable = buffers.len() > 1;
            match buffers.last_mut() {
                Some(last) if mergeable && last.as_ptr_range().end == chunk.as_ptr() => {
                    // SAFETY: both chunks are adjacent parts of the same mapping
                    *last = unsafe {
                        core::slice::from_raw_parts(last.as_ptr(), last.len() + chunk.len())
                    };
                }
                _ => buffers.push(chunk),
            }
        }
    }
    Ok(buffers)
}

async fn write_error(stream: &mut TcpStream, message: String) -> std::io::Result<()> {
    warn!("Failed to serve remote data request: {}", message);
    let mut response = Vec::with_capacity(5 + message.len());
    response.push(STATUS_ERROR);
    response.extend((message.len() as u32).to_le_bytes());
    response.extend(message.as_bytes());
    stream.write_all(&response).await
}

async fn serve_requests(
    stream: &mut TcpStream,
    export_registry: &ExportRegistry,
    semaphore: &Semaphore,
) -> std::io::Result<()> {
    let mut header = [0u8; HEADER_SIZE];
    let mut entries = Vec::new();
    loop {
        match stream.read_exact(&mut header).await {
            Ok(_) => (),
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(err) => return Err(err),
        }
        let permit = semaphore.acquire().await.unwrap();
        let count = u32::from_le_bytes(header[2..].try_into().unwrap()) as usize;
        let entry_size = match header[1] {
            OP_GET => GET_ENTRY_SIZE,
            OP_DELETE => DELETE_ENTRY_SIZE,
            _ => 0,
        };
        if header[0] != MAGIC || entry_size == 0 || count > MAX_REQUEST_ENTRIES {
            // the length of the request is unknown, so the connection cannot be used anymore
            return write_error(stream, format!("Malformed request header {:?}", header)).await;
        }
        entries.resize(count * entry_size, 0);
        stream.read_exact(&mut entries).await?;
        let mut words = entries
            .as_chunks::<{ size_of::<u64>() }>()
            .0
            .iter()
            .map(|word| u64::from_le_bytes(*word));

        if header[1] == OP_DELETE {
            let result = export_registry.delete_multiple_data(words);
            drop(permit);
            match result {
                Ok(()) => stream.write_all(&[STATUS_OK]).await?,
                Err(err) => write_error(stream, format!("Delete failed with: {}", err)).await?,
            }
            continue;
        }

        let ranges: Vec<ItemRange> = (0..count)
            .map(|_| ItemRange {
                data_id: words.next().unwrap(),
                offset: words.next().unwrap() as usize,
                length: words.next().unwrap() as usize,
            })
            .collect();
        let ids = ranges.iter().map(|range| range.data_id).collect();
        let exports = match export_registry.get_multiple_data(ids) {
            Ok(exports) => exports,
            Err(err) => {
                drop(permit);
                write_error(stream, format!("Get failed with: {}", err)).await?;
                continue;
            }
        };
        drop(permit);
        match response_buffers(&ranges, &exports) {
            Ok(buffers) => write_all_vectored(stream, &buffers).await?,
            Err(err) => write_error(stream, format!("Get failed with: {}", err)).await?,
        }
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
                let (mut stream, _) = connection_pair.unwrap();
                if let Err(err) = stream.set_nodelay(true) {
                    warn!("Failed to set nodelay on data connection: {}", err);
                }
                let semaphore = semaphore.clone();
                let export_registry = export_registry.clone();
                tokio::task::spawn(async move {
                    if let Err(err) = serve_requests(&mut stream, &export_registry, &semaphore).await {
                        debug!("Data connection closed with error: {}", err);
                    }
                });
            }
            _ = sigterm_stream.recv() => return,
            _ = sigint_stream.recv() => return,
            _ = sigquit_stream.recv() => return,
        }
    }
}

#[cfg(all(test, feature = "kvm"))]
mod tests {
    use super::*;
    use dandelion_commons::DomainError;
    use machine_interface::function_driver::system_driver::set_io_body_domain;
    use memory::context::{
        kvm::{KvmMemoryDomain, PAGE_SIZE},
        read_only::ReadOnlyContext,
        MemoryDomain, MemoryResource,
    };
    use std::{thread, time::Duration};

    const ITEM_SIZES: [usize; 4] = [3 * PAGE_SIZE + 5, 7, 0, 5 * PAGE_SIZE + 1];

    fn source_data() -> Vec<u8> {
        (0..ITEM_SIZES.iter().sum::<usize>())
            .map(|i| (i % 251) as u8)
            .collect()
    }

    fn source_context() -> Arc<Context> {
        Arc::new(ReadOnlyContext::from_boxed(source_data().into_boxed_slice()).unwrap())
    }

    /// Exports `ITEM_SIZES` items, back to back in one context, into `registry`.
    fn export_items(source: &Arc<Context>, registry: &ExportRegistry) -> Vec<(usize, DataItem)> {
        let mut offset = 0;
        ITEM_SIZES
            .iter()
            .enumerate()
            .map(|(index, &size)| {
                let pos = Position { offset, size };
                offset += size;
                let local = LocalData {
                    ctx: source.clone(),
                    pos,
                };
                let remote = registry.insert_function(local, None);
                let item = DataItem::new(String::new(), index as u32, ItemData::Remote(remote));
                (index, item)
            })
            .collect()
    }

    /// Serves `registry` as node 1 on `port` until the returned runtime is dropped.
    fn serve(port: u16, registry: ExportRegistry) -> tokio::runtime::Runtime {
        let _ = CONCURRENCY_LIMIT.set(4);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.spawn(service_loop(port, registry));
        while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
            thread::sleep(Duration::from_millis(10));
        }
        runtime
    }

    fn client(port: u16) -> TcpRemoteDataClient {
        TcpRemoteDataClient::new(
            BTreeMap::from([(1, format!("http://127.0.0.1:{}", port))]),
            ExportRegistry::new(0),
        )
    }

    fn assert_request_failed<T>(result: DandelionResult<T>) {
        assert!(matches!(
            result.err().unwrap().error,
            DandelionError::Multinode(MultinodeError::RequestFailed(_))
        ));
    }

    /// Exports `ITEM_SIZES` items on `port` and fetches them in one request.
    fn fetch_items(port: u16) -> DandelionResult<Vec<(usize, DataItem)>> {
        let registry = ExportRegistry::new(1);
        let metadata = export_items(&source_context(), &registry);
        let runtime = serve(port, registry);
        runtime.block_on(client(port).resolve_multiple_data(&metadata))
    }

    /// Checks the content of the first items, and if `is_kvm` is given, the kind of their context.
    fn check_items(resolved: &[(usize, DataItem)], is_kvm: Option<bool>) {
        let source = source_data();
        let mut source_offset = 0;
        for ((set_index, item), size) in resolved.iter().zip(ITEM_SIZES) {
            let local = item.local_ref().unwrap();
            assert_eq!(*set_index, item.key as usize);
            if let Some(is_kvm) = is_kvm {
                assert_eq!(is_kvm, matches!(local.ctx.context, ContextType::Kvm(_)));
            }
            assert_eq!(0, local.pos.offset % MIN_REMAP_ALIGNMENT);
            assert_eq!(size, local.pos.size);
            let mut read_back = vec![0u8; size];
            local.ctx.read(local.pos.offset, &mut read_back).unwrap();
            assert_eq!(&source[source_offset..source_offset + size], read_back);
            source_offset += size;
        }
    }

    /// The io body domain is global, so the tests that fetch run one after the other.
    #[test_log::test]
    fn remote_data_exchange() {
        remote_items_are_fetched_into_io_body_domain();
        errors_keep_the_connection_usable_and_deletes_work();
        idle_connections_closed_by_the_remote_are_replaced();
    }

    fn remote_items_are_fetched_into_io_body_domain() {
        let domain = KvmMemoryDomain::init(MemoryResource::Anonymous { size: 2 << 20 }).unwrap();
        set_io_body_domain(Arc::new(domain));
        check_items(&fetch_items(9110).unwrap(), Some(true));

        // leave 4 free pages, fewer than the items need
        let mut filler = io_body_domain().unwrap().acquire_context(2 << 20).unwrap();
        filler.write(0, &vec![0u8; (511 - 4) * PAGE_SIZE]).unwrap();
        assert!(matches!(
            fetch_items(9111).err().unwrap().error,
            DandelionError::DomainError(DomainError::ReachedCapacity)
        ));
    }

    fn errors_keep_the_connection_usable_and_deletes_work() {
        let registry = ExportRegistry::new(1);
        let metadata = export_items(&source_context(), &registry);
        let runtime = serve(9112, registry.clone());
        let client = client(9112);

        let size = ITEM_SIZES[3];
        let (context, position) = runtime
            .block_on(client.resolve_remote_data(RemoteData::new(1, 3, size)))
            .unwrap();
        let mut read_back = vec![0u8; size];
        context.read(position.offset, &mut read_back).unwrap();
        assert_eq!(
            source_data()[ITEM_SIZES[..3].iter().sum::<usize>()..],
            read_back
        );

        assert_request_failed(
            runtime.block_on(client.resolve_remote_data(RemoteData::new(1, 9, 1))),
        );
        assert_request_failed(runtime.block_on(client.resolve_remote_data(RemoteData::new(
            1,
            3,
            size + 1,
        ))));
        runtime
            .block_on(client.delete_remote_data(1, vec![3]))
            .unwrap();
        assert!(registry.fetch_context(3).is_err());
        assert_request_failed(runtime.block_on(client.delete_remote_data(1, vec![3])));
        assert_request_failed(runtime.block_on(client.resolve_multiple_data(&metadata)));
        check_items(
            &runtime
                .block_on(client.resolve_multiple_data(&metadata[..3]))
                .unwrap(),
            None,
        );

        // the unknown id fails the batch, the known ones are still deleted
        assert_request_failed(runtime.block_on(client.delete_remote_data(1, vec![0, 9, 2])));
        assert!(registry.fetch_context(0).is_err());
        assert!(registry.fetch_context(1).is_ok());
        assert!(registry.fetch_context(2).is_err());
        runtime
            .block_on(client.delete_remote_data(1, vec![1]))
            .unwrap();
        runtime.block_on(registry.empty());
        assert_eq!(1, client.idle_connections.lock().unwrap()[&1].len());
    }

    fn idle_connections_closed_by_the_remote_are_replaced() {
        let client_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let client = client(9113);
        for _ in 0..2 {
            let registry = ExportRegistry::new(1);
            let metadata = export_items(&source_context(), &registry);
            let server_runtime = serve(9113, registry);
            let resolved = client_runtime
                .block_on(client.resolve_multiple_data(&metadata))
                .unwrap();
            check_items(&resolved, None);
            assert_eq!(1, client.idle_connections.lock().unwrap()[&1].len());
            // closes the idle connection
            drop(server_runtime);
        }
    }

    #[test]
    fn local_items_are_referenced_not_fetched() {
        let source = source_context();
        let registry = ExportRegistry::new(0);
        let metadata = export_items(&source, &registry);
        // no data server is configured, so any request would fail
        let client = TcpRemoteDataClient::new(BTreeMap::new(), registry.clone());
        let resolved =
            futures::executor::block_on(client.resolve_multiple_data(&metadata)).unwrap();
        registry.clear_exported_data();

        let data = source_data();
        let mut offset = 0;
        for ((set_index, item), size) in resolved.iter().zip(ITEM_SIZES) {
            let local = item.local_ref().unwrap();
            assert_eq!(*set_index, item.key as usize);
            assert!(Arc::ptr_eq(&source, &local.ctx));
            assert_eq!((offset, size), (local.pos.offset, local.pos.size));
            let mut read_back = vec![0u8; size];
            local.ctx.read(offset, &mut read_back).unwrap();
            assert_eq!(&data[offset..offset + size], read_back);
            offset += size;
        }
        assert_eq!(ITEM_SIZES.len(), resolved.len());
    }
}
