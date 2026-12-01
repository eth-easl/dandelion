#[cfg(feature = "at-least-once")]
use crate::function_driver::functions::SystemFunction;
use crate::{
    composition::join_iterator::JoinIterator, function_driver::system_driver::IoData,
    memory_domain::Context, DataItem, DataSet, Position,
};
use dandelion_commons::{
    err_dandelion, DandelionError, DandelionResult, FunctionId, MultinodeError,
};
use log::{debug, error, trace};
use std::{
    cmp,
    collections::BTreeMap,
    future::Future,
    ops::Deref,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, OnceLock,
    },
    vec,
};
use tokio::sync::{mpsc, watch};

mod join_iterator;

#[cfg(test)]
mod composition_tests;

// TODO: determine suitable value here or come up with a better idea
pub const DEFAULT_AUTOSHARDING_OFFLOAD_CONST: usize = 2;

/// A composition has a composition wide id space that maps ids of
/// the input and output sets to sets of individual functions to a unified
/// namespace. The ids in this namespace are used to find out which
/// functions have become ready.
#[derive(Clone, Debug)]
pub struct Composition {
    pub dependencies: Vec<FunctionDependencies>,
    pub output_map: BTreeMap<usize, usize>,
}

/// Modes for the composition set iteratior to return sharding
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ShardingMode {
    All,
    Each,
    Key,
    AnyEach,
    AnyKey,
}

// TODO remove  one of left/right to simplify handling, push switching order into the parsing layer
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum JoinStrategy {
    Inner,
    Left,
    Right,
    Outer,
    /// Produces the cross product of each set on both sides of the join.
    /// If this is used for further joins, the keys of the right set of the cross join are used.
    Cross,
}

/// Describes an input set the function dependencies of a composition.
#[derive(Clone, Copy, Debug)]
pub struct InputSetDescriptor {
    /// the composition wide set id corresponding to this input set
    pub composition_id: usize,
    /// the sharding mode to apply
    pub sharding: ShardingMode,
    /// If false, the set needs to contain at least one item for the function to run.
    pub optional: bool,
}

#[derive(Clone, Debug)]
pub struct FunctionDependencies {
    pub function: FunctionId,
    /// Input set dependencies, function local set ids are given implicitly by the vector index of the descriptor
    pub input_set_ids: Vec<Option<InputSetDescriptor>>,
    pub join_info: (Vec<usize>, Vec<JoinStrategy>),
    /// the composition ids for the output sets of the function,
    /// if the id is none, that set is not needed for the composition
    pub output_set_ids: Vec<Option<usize>>,
}

impl ShardingMode {
    pub fn from_parser_sharding(sharding: &dparser::Sharding) -> Self {
        match sharding {
            dparser::Sharding::All => Self::All,
            dparser::Sharding::Keyed => Self::Key,
            dparser::Sharding::Each => Self::Each,
            dparser::Sharding::AnyKeyed => Self::AnyKey,
            dparser::Sharding::AnyEach => Self::AnyEach,
        }
    }
}

impl JoinStrategy {
    pub fn from_parser_strategy(sharding: &dparser::JoinFilterStrategy) -> Self {
        match sharding {
            dparser::JoinFilterStrategy::Inner => Self::Inner,
            dparser::JoinFilterStrategy::Left => Self::Left,
            dparser::JoinFilterStrategy::Right => Self::Right,
            dparser::JoinFilterStrategy::Full => Self::Outer,
            dparser::JoinFilterStrategy::Cross => panic!("Parser should not produce cross"),
        }
    }
}

#[derive(Debug)]
struct AnySetGroup {
    largest_set_size: usize,
    max_partitions: usize,
    target_partitions: usize,
    min_set_bytes: usize,
    processed: bool,
}

impl AnySetGroup {
    fn new(largest_set_size: usize, min_set_bytes: usize, max_partitions: usize) -> Self {
        // if the largest set size is zero it is considered unknown (e.g. contains system function
        // reference items) -> setting a target_partitions value of 0 leads to max sharding
        if largest_set_size == 0 {
            Self {
                largest_set_size,
                max_partitions,
                target_partitions: 0,
                min_set_bytes,
                processed: true,
            }
        } else {
            Self {
                largest_set_size,
                max_partitions,
                target_partitions: 1,
                min_set_bytes,
                processed: false,
            }
        }
    }
}

// TODO: move this to the queue when refactoring the project parts structure
/// Contains system information used by the sharding policy.
pub struct SystemInfo {
    /// The number of local compute cores in the system (as a watcher so we can update remote nodes
    /// if the local core count changes).
    pub num_local_cores_watcher: watch::Receiver<usize>,
    pub num_local_cores_sender: watch::Sender<usize>,
    /// The number of remote compute cores in the system.
    pub num_remote_cores: AtomicUsize,
}

pub struct AnyShardingParams {
    /// A reference to the current system information maintained by the queue.
    pub sys_info: Arc<SystemInfo>,
    /// A constant that estimates the offload overhead when determining the number of partitions.
    pub offload_const: usize,
}

pub enum AnyShardingMode {
    /// Use the maximum number of partiions (`AnyKey` becomes `Key`, `AnyEach` becomes `Each`).
    MaxSharding,
    /// Use a fixed target number of partitions.
    FixedSharding(usize),
    /// Compute an "optimal" target number of partitions.
    AutoSharding(AnyShardingParams),
}

/// Struct that has all locations belonging to one set, that is potentially spread over multiple contexts.
/// Should only be constructed from a context, returning a list of all sets in the contexts content.
/// By construction, empty sets should not be allowed to exist, as they should return None instead on construction
/// This version of the struct is guaranteed to only contain data that is in local memory.
#[derive(Debug, Clone)]
pub struct LocalCompositionSet {
    /// Each tuple in the list contains the DataItem with the metadata and the Context in which the item is stored.
    /// The data: Position of the DataItem refers to offset and size within the Context.
    item_list: Vec<(DataItem, Arc<Context>)>,
    set_name: String,
}

impl LocalCompositionSet {
    pub fn len(&self) -> usize {
        self.item_list.len()
    }

    pub fn is_empty(&self) -> bool {
        self.item_list.is_empty()
    }

    pub fn get_name(&self) -> &String {
        &self.set_name
    }

    // This is used on the frontend, to be depricated when we change function registration serialziation
    // DO NOT ADD USAGE
    pub fn from_byte_items(items: Vec<(String, Vec<u8>)>) -> Self {
        Self {
            item_list: items
                .into_iter()
                .map(|(name, data)| {
                    (
                        DataItem {
                            ident: name,
                            data: Position {
                                offset: 0,
                                size: data.len(),
                            },
                            key: 0,
                        },
                        Arc::new(
                            crate::memory_domain::read_only::ReadOnlyContext::from_boxed(
                                data.into_boxed_slice(),
                            )
                            .unwrap(),
                        ),
                    )
                })
                .collect(),
            // This is only used for static sets from function registration, which will get a name from the metadata
            set_name: String::new(),
        }
    }

    pub fn to_byte_items(&self) -> DandelionResult<Vec<(String, Vec<u8>)>> {
        self.item_list
            .iter()
            .map(|(item, context)| {
                let bytes = crate::memory_domain::ContextTrait::get_chunk_ref(
                    context.as_ref(),
                    item.data.offset,
                    item.data.size,
                )?;
                Ok((item.ident.clone(), bytes.to_vec()))
            })
            .collect()
    }
}

/// Iterator over a reference of the composition set, not taking ownership
impl<'origin> IntoIterator for &'origin LocalCompositionSet {
    type Item = &'origin (DataItem, Arc<Context>);
    type IntoIter = std::slice::Iter<'origin, (DataItem, Arc<Context>)>;
    fn into_iter(self) -> Self::IntoIter {
        self.item_list.iter()
    }
}

/// Iterator taking ownership of the Compositon set
impl IntoIterator for LocalCompositionSet {
    type Item = (DataItem, Arc<Context>);
    type IntoIter = std::vec::IntoIter<(DataItem, Arc<Context>)>;
    fn into_iter(self) -> Self::IntoIter {
        self.item_list.into_iter()
    }
}

// TODO: find a more reasonable place for RemoteData and RemoteDataClient
#[derive(Clone, Debug)]
pub struct RemoteData {
    inner: Arc<RemoteDataInner>,
}

/// TODO: for the ones we create locally we are going through the sender too,
/// think if it would be easiert to have a enum in the delete sender to perform local drop directly.
#[derive(Debug)]
pub struct RemoteDataInner {
    pub node_id: u64,
    pub incarnation: u64,
    pub data_id: u64,
    delete_sender: Option<mpsc::UnboundedSender<RemoteData>>,
}

impl RemoteData {
    pub fn new(node_id: u64, incarnation: u64, data_id: u64) -> Self {
        Self {
            inner: Arc::new(RemoteDataInner {
                node_id,
                incarnation,
                data_id,
                delete_sender: None,
            }),
        }
    }

    pub fn durable(node_id: u64, data_id: u64) -> Self {
        Self::new(node_id, 0, data_id)
    }

    pub fn delete_on_drop(
        node_id: u64,
        incarnation: u64,
        data_id: u64,
        delete_sender: mpsc::UnboundedSender<RemoteData>,
    ) -> Self {
        Self {
            inner: Arc::new(RemoteDataInner {
                node_id,
                incarnation,
                data_id,
                delete_sender: Some(delete_sender),
            }),
        }
    }
}

impl Deref for RemoteData {
    type Target = RemoteDataInner;

    fn deref(&self) -> &Self::Target {
        self.inner.as_ref()
    }
}

impl Drop for RemoteDataInner {
    fn drop(&mut self) {
        if let Some(delete_sender) = &self.delete_sender {
            if let Err(err) = delete_sender.send(RemoteData::new(
                self.node_id,
                self.incarnation,
                self.data_id,
            )) {
                error!(
                    "Failed to send remote data deletion message for node_id {}, data_id {}: {}",
                    self.node_id, self.data_id, err
                );
            }
        }
    }
}

pub trait RemoteDataClient: Send + Sync {
    fn local_node_id(&self) -> u64;

    fn resolve_remote_data(
        &self,
        // Since this assumes ownership should be careful not to drop until we have the data
        data: RemoteData,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<(Arc<Context>, Position)>> + Send + '_>>;

    /// Returns a single context containing all the items that were fetched and updates
    /// their position metadata accordingly, preserving metadata length and order.
    fn resolve_multiple_data<'meta>(
        &'meta self,
        // Metadata needs to be updated, since the offsets are not correctly set yet
        metadata: &'meta mut Vec<(usize, DataItem)>,
        // Since this assumes ownership should be careful not to drop until we have the data
        data: Vec<RemoteData>,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<Arc<Context>>> + Send + 'meta>>;

    fn delete_remote_data(
        &self,
        data: RemoteData,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<()>> + Send + '_>>;

    /// Returns the stored size of a durable export, or `None` when its node no longer has it.
    #[cfg(feature = "at-least-once")]
    fn durable_data_size(
        &self,
        data: RemoteData,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<Option<usize>>> + Send + '_>>;

    /// Persists successful lazy-I/O outputs locally and queues their delivery to the owner.
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    fn publish_io_completion(
        &self,
        completion: IoCoordinationCompletion,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<()>> + Send + '_>>;

    /// Resolves one logical lazy I/O operation through its owner. The first caller is elected to
    /// execute the operation; concurrent callers wait for, or reuse, its published result.
    #[cfg(feature = "exactly-once")]
    fn resolve_io(
        &self,
        request: IoResolveRequest,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<IoResolveOutcome>> + Send + '_>>;

    /// Publishes the terminal result of a won lazy I/O resolution to its owner.
    #[cfg(feature = "exactly-once")]
    fn publish_io_resolution(
        &self,
        completion: IoCoordinationCompletion,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<()>> + Send + '_>>;

    #[cfg(feature = "exactly-once")]
    fn release_io_claim(
        &self,
        owner_node_id: u64,
        key: IoRequest,
        claim_id: IoClaimId,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<()>> + Send + '_>>;

    #[cfg(feature = "exactly-once")]
    fn clear_io_coordination(
        &self,
        run_id: dandelion_commons::RunId,
    ) -> Pin<Box<dyn Future<Output = DandelionResult<()>> + Send + '_>>;
}

/// Stable identity of one logical IO input, shared by coordination and recovery.
#[cfg(feature = "at-least-once")]
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct IoRequestId {
    pub run_id: dandelion_commons::RunId,
    pub io_path: crate::function_driver::system_driver::IoPath,
    pub request_item_index: usize,
}

/// An owner's process incarnation and its sequence number for a grant.
#[cfg(feature = "at-least-once")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IoClaimId {
    pub owner_incarnation: u64,
    pub sequence: u64,
}

/// An IO request's identity and descriptive execution metadata.
#[cfg(feature = "at-least-once")]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IoRequest {
    pub id: IoRequestId,
    pub function: SystemFunction,
    pub identifier: String,
    pub item_key: u64,
}

#[cfg(feature = "exactly-once")]
#[derive(Clone, Debug)]
pub struct IoResolveRequest {
    pub owner_node_id: u64,
    pub key: IoRequest,
    pub set_index: usize,
    /// The owner inlines owner-local request bytes in the winning resolve response. A reference to
    /// a third node is preserved so the winner can fetch it directly without owner proxying.
    pub original_data: Option<(RemoteData, usize)>,
}

#[cfg(feature = "exactly-once")]
#[derive(Clone, Debug)]
pub enum IoResolveOutcome {
    Execute {
        input: Option<IoResolveInput>,
        claim_id: IoClaimId,
    },
    Completed {
        data: RemoteData,
    },
    Failed(String),
}

#[cfg(feature = "exactly-once")]
#[derive(Clone, Debug)]
pub enum IoResolveInput {
    Inline {
        context: Arc<Context>,
        position: Position,
    },
    Remote {
        data: RemoteData,
        size: usize,
    },
}

#[cfg(feature = "at-least-once")]
#[derive(Clone, Debug)]
pub enum IoCompletionOutcome {
    Completed(Vec<IoCompletedOutput>),
    Failed(String),
}

#[cfg(feature = "at-least-once")]
#[derive(Clone, Debug)]
pub struct IoCompletedOutput {
    pub item: DataItem,
    pub context: Arc<Context>,
}

#[cfg(feature = "at-least-once")]
#[derive(Clone, Debug)]
pub struct IoCoordinationCompletion {
    pub owner_node_id: u64,
    pub key: IoRequest,
    pub outcome: IoCompletionOutcome,
    pub recorder: Option<dandelion_commons::records::Recorder>,
    pub claim_id: Option<IoClaimId>,
}

static REMOTE_DATA_CLIENT: OnceLock<Arc<dyn RemoteDataClient>> = OnceLock::new();

pub fn set_remote_data_client(client: Arc<dyn RemoteDataClient>) {
    let _ = REMOTE_DATA_CLIENT.set(client);
}

pub fn get_remote_data_client() -> DandelionResult<Arc<dyn RemoteDataClient>> {
    match REMOTE_DATA_CLIENT.get() {
        Some(client) => Ok(client.clone()),
        None => {
            err_dandelion!(DandelionError::Multinode(MultinodeError::ConfigError(
                "No remote data client configured".to_string(),
            )))
        }
    }
}

/// Enum to represent data in a composition set.
#[derive(Clone, Debug)]
pub enum ItemData {
    /// Data that is available locally on the node to use for computation.
    LocalData(Arc<Context>),
    /// Data that is already on another node and can be fetched from there.
    RemoteData(RemoteData),
    /// Data that needs to be fetched using an IO function.
    IoData(IoData),
    #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
    CoordinatedIoData(crate::function_driver::system_driver::CoordinatedIoData),
}

/// Struct contianing refences for all data belonging to one set.
/// Refences can either be to local data stored in contexts (from inputs or produced by functions running locally),
/// or references to data that needs to be fetched remotely, either from another node or with an IO function.
/// By construction, empty sets should not be allowed to exist, as they should return None instead on construction
#[derive(Clone, Debug)]
pub struct CompositionSet {
    /// Each tuple in the list contains the DataItem with the metadata and the Context in which the item is stored.
    /// The data: Position of the DataItem refers to offset and size within the Context.
    item_list: Vec<(DataItem, ItemData)>,
    set_name: String,
    non_local_items: usize,
    /// The total data size of all items in the set
    total_size: usize,
}

impl CompositionSet {
    pub fn len(&self) -> usize {
        self.item_list.len()
    }

    pub fn is_empty(&self) -> bool {
        self.item_list.is_empty()
    }

    pub fn size(&self) -> usize {
        self.total_size
    }

    pub fn get_name(&self) -> &String {
        &self.set_name
    }

    pub fn is_local(&self) -> bool {
        self.non_local_items == 0
    }

    pub fn into_local(self) -> LocalCompositionSet {
        let CompositionSet {
            item_list,
            set_name,
            non_local_items,
            total_size: _,
        } = self;
        debug_assert_eq!(0, non_local_items);
        LocalCompositionSet {
            item_list: item_list
                .into_iter()
                .map(|(item, data)| match data {
                    ItemData::LocalData(context) => (item, context),
                    _ => panic!("Converting CompositionSet with non local items"),
                })
                .collect(),
            set_name,
        }
    }

    pub fn from_context(mut context: Context) -> Vec<Option<Self>> {
        // take the content from the context before putting it into an arc
        let sets = core::mem::take(&mut context.content);
        let context_arc = Arc::new(context);
        sets.into_iter()
            .map(|set_option| {
                if let Some(set) = set_option {
                    let DataSet { ident, buffers } = set;
                    if buffers.is_empty() {
                        None
                    } else {
                        let mut item_list = Vec::with_capacity(buffers.len());
                        let mut total_size = 0;
                        for item in buffers.into_iter() {
                            total_size += item.data.size;
                            item_list.push((item, ItemData::LocalData(context_arc.clone())));
                        }
                        Some(CompositionSet {
                            item_list,
                            set_name: ident,
                            non_local_items: 0,
                            total_size,
                        })
                    }
                } else {
                    None
                }
            })
            .collect()
    }

    /// Constructs a set in the supplied item order. Keyed consumers sort their own inputs.
    pub fn from_item_list(set_name: String, item_list: Vec<(DataItem, ItemData)>) -> Option<Self> {
        if item_list.is_empty() {
            None
        } else {
            let mut non_local_items = 0;
            let mut total_size = 0;
            for (item, data) in &item_list {
                if let ItemData::LocalData(_) = data {
                } else {
                    non_local_items += 1;
                }
                total_size += item.data.size;
            }
            Some(Self {
                non_local_items,
                item_list,
                set_name,
                total_size,
            })
        }
    }

    pub fn from_sorted_items(
        set_name: String,
        item_list: Vec<(DataItem, ItemData)>,
        total_size: usize,
        non_local_items: usize,
    ) -> Option<Self> {
        if item_list.is_empty() {
            None
        } else {
            Some(Self {
                non_local_items,
                item_list,
                set_name,
                total_size,
            })
        }
    }

    /// Concatenates sets in vector order, preserving each set's item order.
    /// The vec is empty after the call.
    pub fn combine(sets: &mut Vec<CompositionSet>) -> Option<CompositionSet> {
        let mut sets = sets.drain(..);
        let mut set = sets.next()?;
        for new_set in sets {
            let CompositionSet {
                item_list,
                non_local_items,
                total_size,
                ..
            } = new_set;
            set.item_list.extend(item_list);
            set.non_local_items += non_local_items;
            set.total_size += total_size;
        }
        Some(set)
    }
}

/// Iterator over a reference of the composition set, not taking ownership
impl<'origin> IntoIterator for &'origin CompositionSet {
    type Item = &'origin (DataItem, ItemData);
    type IntoIter = std::slice::Iter<'origin, (DataItem, ItemData)>;
    fn into_iter(self) -> Self::IntoIter {
        self.item_list.iter()
    }
}

/// Iterator taking ownership of the Compositon set
impl IntoIterator for CompositionSet {
    type Item = (DataItem, ItemData);
    type IntoIter = std::vec::IntoIter<(DataItem, ItemData)>;
    fn into_iter(self) -> Self::IntoIter {
        self.item_list.into_iter()
    }
}

/// A more concise display for the composition set that does not print the entire Context contents.
impl core::fmt::Display for CompositionSet {
    fn fmt(&self, f: &mut core::fmt::Formatter) -> core::fmt::Result {
        write!(f, "items: [")?;
        for (item, data) in self.item_list.iter() {
            write!(f, "(item: {:?}, ", item)?;
            match data {
                ItemData::LocalData(context) => write!(
                    f,
                    "LocalData: {{ context: {:?}, size: {}, state: {:?} }})",
                    context.context, context.size, context.state
                ),
                ItemData::IoData(data) => write!(f, "IoData: {:?}", data),
                #[cfg(any(feature = "checkpointed-at-least-once", feature = "exactly-once"))]
                ItemData::CoordinatedIoData(data) => write!(f, "CoordinatedIoData: {:?}", data),
                ItemData::RemoteData(data) => write!(f, "RemoteData: {:?})", data),
            }?;
        }
        write!(f, "]")
    }
}

/// Computes the sharding for the given sets following the given join order and join strategies.
/// The `join_order` vector is expected to be of length `sets.len()`, the `join_strategies` vector
/// is expected to be of size `sets.len() - 1`.
///
/// Based on the any sharding mode the function uses the system information to determine a suitable
/// number of partitions and then tries to shard `AnyEach` and `AnyKey` sets accordingly if possible.
/// If an `AnyShardingMode::MaxSharding` is given it will create the maximum possible partitions
/// (i.e. `AnyKey` becomes `Key` and `AnyEach` becomes `Each`).
///
/// The `min_set_size` is used to create `any` set shards of at least that size and is ignored if
/// set to 0.
pub fn get_sharding(
    mut sets: Vec<Option<(ShardingMode, CompositionSet)>>,
    join_order: Vec<usize>,
    join_strategies: Vec<JoinStrategy>,
    any_sharding_mode: &AnyShardingMode,
    mut min_set_bytes: Vec<usize>,
) -> Vec<Vec<Option<CompositionSet>>> {
    let set_num = sets.len();
    debug_assert_eq!(join_order.len(), set_num);
    debug_assert_eq!(
        join_strategies.len(),
        if set_num == 0 { 0 } else { set_num - 1 }
    );
    min_set_bytes.resize(set_num, 0);

    trace!(
        "Computing sharding using sets: {:?}, join_order: {:?}, join_strategies: {:?}.",
        sets,
        join_order,
        join_strategies
    );
    let mut final_sharding = Vec::new();
    if set_num == 0 {
        trace!("Found empty sharding.");
        return final_sharding;
    }

    // first create the iterators for any keyed shardings
    let mut key_join_iter = None;
    let mut fixed_partitions = 1;
    let mut join_group_key_set: Vec<u32> = vec![];
    let mut i = 0;
    while i < set_num {
        let set_idx = join_order[i];
        if let Some((sharding, set)) = sets[set_idx].take() {
            if sharding != ShardingMode::Key {
                if !join_group_key_set.is_empty() {
                    fixed_partitions *= join_group_key_set.len();
                    join_group_key_set.clear();
                }
                sets[set_idx] = Some((sharding, set)); // put back into sets
                break; // continue building all other iterators in the second loop
            }

            let strategy = if i > 0 {
                join_strategies[i - 1]
            } else {
                JoinStrategy::Cross
            };

            if strategy == JoinStrategy::Cross && !join_group_key_set.is_empty() {
                fixed_partitions *= join_group_key_set.len();
                join_group_key_set.clear();
            }

            key_join_iter = join_iterator::SetKeyIterator::new(
                key_join_iter,
                set,
                strategy,
                set_idx,
                &mut join_group_key_set,
            );
        }
        i += 1;
    }

    // second create the iterators for all remaining shardings
    let mut any_set_groups = Vec::new();
    let mut join_iter = key_join_iter.map(|i| i as Box<dyn JoinIterator>);
    while i < set_num {
        let set_idx = join_order[i];
        if let Some((sharding, set)) = sets[set_idx].take() {
            match sharding {
                ShardingMode::All => {
                    join_iter =
                        join_iterator::SetAllIterator::new_join_iter(join_iter, set, set_idx);
                }
                ShardingMode::Each => {
                    let partitions;
                    (join_iter, partitions) =
                        join_iterator::SetEachIterator::new_join_iter(join_iter, set, set_idx);
                    fixed_partitions *= partitions;
                }
                ShardingMode::AnyEach => {
                    let (any_join_iter, largest_set_size, min_set_size, max_partitions) =
                        join_iterator::AnyIterator::new_join_iter(
                            join_iter,
                            vec![set],
                            vec![],
                            vec![set_idx],
                            sharding,
                            &min_set_bytes[i..(i + 1)],
                        );
                    if max_partitions > 0 {
                        any_set_groups.push(AnySetGroup::new(
                            largest_set_size,
                            min_set_size,
                            max_partitions,
                        ));
                    }
                    join_iter = any_join_iter.map(|i| i as Box<dyn JoinIterator>);
                }
                ShardingMode::AnyKey => {
                    // get all sets that are joined together (i.e. find the next cross join)
                    let mut joined_sets = vec![set];
                    let mut joined_set_idcs = vec![set_idx];
                    let mut joined_strategies = vec![];
                    let start_idx = i;
                    while i + 1 < join_order.len() {
                        let next_strategy = join_strategies[i];
                        if next_strategy != JoinStrategy::Cross {
                            let next_set_idx = join_order[i + 1];
                            // if the set is none we just skip it -> this allows for empty optional sets
                            if let Some((_, set)) = sets[next_set_idx].take() {
                                joined_sets.push(set);
                                joined_set_idcs.push(next_set_idx);
                                joined_strategies.push(next_strategy);
                            }
                            i += 1;
                        } else {
                            // a cross join breaks the chain
                            break;
                        }
                    }

                    let (any_join_iter, largest_set_size, min_set_size, max_partitions) =
                        join_iterator::AnyIterator::new_join_iter(
                            join_iter,
                            joined_sets,
                            joined_strategies,
                            joined_set_idcs,
                            sharding,
                            &min_set_bytes[start_idx..(i + 1)],
                        );
                    if max_partitions > 0 {
                        any_set_groups.push(AnySetGroup::new(
                            largest_set_size,
                            min_set_size,
                            max_partitions,
                        ));
                    }
                    join_iter = any_join_iter.map(|i| i as Box<dyn JoinIterator>);
                }
                ShardingMode::Key => {
                    panic!("Expecting key shardings to preceed all other shardings.");
                }
            }
        }
        i += 1;
    }

    // compute the target partitions
    let target_partitions = match any_sharding_mode {
        AnyShardingMode::MaxSharding => 0,
        AnyShardingMode::FixedSharding(n) => *n,
        AnyShardingMode::AutoSharding(params) => {
            let mut total_largest_any_set_sizes = 1;
            let mut total_min_set_sizes = 0;
            for any_group in any_set_groups.iter() {
                total_largest_any_set_sizes *= any_group.largest_set_size;
                total_min_set_sizes += any_group.min_set_bytes;
            }
            if total_largest_any_set_sizes == 0 {
                0
            } else {
                // use a minimal set size of at least 1 for this computation
                let s_min = cmp::max(total_min_set_sizes, 1);
                let c_local = { *params.sys_info.num_local_cores_watcher.borrow() };
                let c_remote = params.sys_info.num_remote_cores.load(Ordering::Acquire);
                if total_largest_any_set_sizes > params.offload_const * s_min * c_local {
                    log::debug!(
                        "Any sets using at most local + remote cores = {}",
                        c_local + c_remote
                    );
                    c_local + c_remote
                } else {
                    log::debug!("Any sets using at most local cores = {}", c_local);
                    c_local
                }
            }
        }
    };

    // compute the partitions for the any shardings
    if fixed_partitions < target_partitions && !any_set_groups.is_empty() {
        let mut leftover_partitions = target_partitions / fixed_partitions;
        loop {
            // find the best suitable set to parallelize over
            let mut best_idx = 0;
            let mut best_dist = 0.0;
            for (i, any_set_group) in any_set_groups.iter().enumerate() {
                // check that we have not yet assigned a partitions to this any set
                if !any_set_group.processed {
                    let remainder = any_set_group.max_partitions % leftover_partitions;
                    if remainder == 0 {
                        best_idx = i;
                        best_dist = 0.0;
                        break;
                    }
                    let dist = (remainder) as f64 / (any_set_group.max_partitions) as f64;
                    if best_dist == 0.0 || dist < best_dist {
                        best_idx = i;
                        best_dist = dist;
                    }
                }
            }

            // if the best set has fewer elements than the leftover parallelization we continue and
            // check if we can find another set to parallelize over in addition to the found one
            if best_dist >= 1.0 {
                any_set_groups[best_idx].target_partitions =
                    any_set_groups[best_idx].max_partitions;
                leftover_partitions /= any_set_groups[best_idx].max_partitions;
                if leftover_partitions <= 1 {
                    break;
                }
                any_set_groups[best_idx].processed = true;
            } else {
                if !any_set_groups[best_idx].processed {
                    any_set_groups[best_idx].target_partitions =
                        cmp::min(leftover_partitions, any_set_groups[best_idx].max_partitions);
                }
                break;
            }
        }
    }
    debug!(
        "Found fixed_partitions: {} and any sets: {:?} (target_partitions: {})",
        fixed_partitions, any_set_groups, target_partitions,
    );
    if target_partitions > 0 {
        trace!("Using any partitions: {:?}", any_set_groups);
        if let Some(iter) = join_iter.as_mut() {
            iter.reduce_any_partitions(any_set_groups);
        }
    }

    // generate the sharding sets
    if let Some(mut iter) = join_iter {
        let mut new_sets = Vec::with_capacity(set_num);
        new_sets.resize(set_num, None);
        iter.fill_in(&mut new_sets);
        final_sharding.push(new_sets);
        while iter.advance() {
            let mut advance_sets = Vec::with_capacity(set_num);
            advance_sets.resize(set_num, None);
            iter.fill_in(&mut advance_sets);
            final_sharding.push(advance_sets);
        }
    }

    trace!("Computed sharding: {:?}", final_sharding);
    final_sharding
}
