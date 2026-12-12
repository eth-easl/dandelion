use std::sync::Arc;
use uuid::Uuid;

pub mod range_pool;
pub mod records;

pub type FunctionId = Arc<String>;
pub type RunId = Uuid;

// TODO define error types, possibly better printing than debug
// TODO make naming consistent and move groups to subtypes, e.g. DomainError -> Domain in main enum
#[derive(Debug, Clone, PartialEq)]
pub enum DandelionError {
    /// errors related to the dispatcher
    Dispatcher(DispatcherError),
    /// errors related to domains themselfs
    DomainError(DomainError),
    /// Error from a promise
    PromiseError(PromiseError),
    /// Function registry errors
    FunctionRegistry(FunctionRegistryError),
    /// Error in the frontend receiveing requests
    RequestError(FrontendError),
    /// Failures in user code or compositions
    UserError(UserError),
    /// Error in inter communication to other nodes
    Multinode(MultinodeError),
    /// trying to use a feature that is not yet implemented
    NotImplemented,
    // errors in configurations
    /// configuration vector was malformed
    MalformedConfig,
    // errors in parsing or creating compositions
    Composition(CompositionError),
    /// parser did not find symbol that it was searching for
    UnknownSymbol,
    // domain and context errors
    /// error creating layout for read only context
    ContextReadOnlyLayout,
    /// context handed to context specific function was wrong type
    ContextMissmatch,
    /// domain could not be allocated because there is no space available
    OutOfMemory,
    /// error when trying to allocate memory
    MemoryAllocationError,
    /// context can't fit additional memory
    ContextFull,
    /// read buffer was misaligned for requested data type
    ReadMisaligned,
    /// tried to read from domain outside of domain bounds
    InvalidRead,
    /// offset handed to writing was not aligned with type to write
    WriteMisaligned,
    /// tried to write to domain ouside of domain bounds
    InvalidWrite,
    /// found a case with a data item that is a set but has no entries
    EmptyDataSet,
    /// error converting pointers or integers
    UsizeTypeConversionError,
    /// context synchronization failed
    ContextSyncError,
    // engine errors
    /// missmatch between the function config the engine expects and the one given
    ConfigMissmatch,
    /// missmatch between the resource an engine was given and what it expects to run on or
    /// the resource doesn't exist
    EngineResourceError,
    /// attempted abort when no function was running
    NoRunningFunction,
    /// attempted to run on already busy engine
    EngineAlreadyRunning,
    /// there was a non recoverable issue with the engine
    EngineError,
    /// asked driver for engine, but there are no more available
    NoEngineAvailable,
    /// there was a non recoverable issue when spawning or running the MMU worker
    MmuWorkerError,
    // system engine errors
    /// The name does not belong to a system function
    InvalidSystemFuncName,
    /// The arguments in the context handed to the system function are malformed or otherwise insufissient
    /// the string identifies the argument that was malformed or gives other information about the issue
    MalformedSystemFuncArg(String),
    /// Argument given to system function was not valid
    InvalidSystemFuncArg(String),
    /// System function did get unexpected response
    SystemFuncResponseError,
    /// Tried to call parser for system function
    CalledSystemFuncParser,
    // Memcached errors
    /// General memcached error
    MemcachedError,
    // metering errors
    /// Mutex for metering was poisoned
    RecordLockFailure,
    /// Call to record time spans were not called in order
    RecorderNotAvailable,
    // Gerneral util errors
    /// error while performing IO on a file
    FileError,
    // protection errors
    /// the function issued a system call outside the authorized list
    UnauthorizedSyscall,
    /// the function triggered a memory protection fault
    SegmentationFault,
    /// other protection errors caused by the function
    OtherProctionError,
    /// Work queue from the dispatcher to the engines is full
    WorkQueueFull,
}

#[derive(Clone, PartialEq)]
pub struct DError {
    pub error: DandelionError,
    origin_file: &'static str,
    origin_line: u32,
    origin_column: u32,
}

impl DError {
    pub fn new(error: DandelionError, file: &'static str, line: u32, column: u32) -> Self {
        DError {
            error,
            origin_file: file,
            origin_line: line,
            origin_column: column,
        }
    }
}

pub fn is_system_error(error: &DandelionError) -> bool {
    match error {
        DandelionError::Multinode(error) => match error {
            // A connection between nodes can come back, so a later attempt may succeed.
            MultinodeError::DataLost(_)
            | MultinodeError::ConnectionFailed(_)
            | MultinodeError::NodeUnavailable(_) => true,
            MultinodeError::DeserializationError(_)
            | MultinodeError::RequestFailed(_)
            | MultinodeError::ConfigError(_)
            | MultinodeError::ProtocolError(_)
            | MultinodeError::BufferGone => false,
        },
        DandelionError::WorkQueueFull => true,
        DandelionError::Dispatcher(_)
        | DandelionError::DomainError(_)
        | DandelionError::PromiseError(_)
        | DandelionError::FunctionRegistry(_)
        | DandelionError::RequestError(_)
        | DandelionError::UserError(_)
        | DandelionError::NotImplemented
        | DandelionError::MalformedConfig
        | DandelionError::Composition(_)
        | DandelionError::UnknownSymbol
        | DandelionError::ContextReadOnlyLayout
        | DandelionError::ContextMissmatch
        | DandelionError::OutOfMemory
        | DandelionError::MemoryAllocationError
        | DandelionError::ContextFull
        | DandelionError::ReadMisaligned
        | DandelionError::InvalidRead
        | DandelionError::WriteMisaligned
        | DandelionError::InvalidWrite
        | DandelionError::EmptyDataSet
        | DandelionError::UsizeTypeConversionError
        | DandelionError::ContextSyncError
        | DandelionError::ConfigMissmatch
        | DandelionError::EngineResourceError
        | DandelionError::NoRunningFunction
        | DandelionError::EngineAlreadyRunning
        | DandelionError::EngineError
        | DandelionError::NoEngineAvailable
        | DandelionError::MmuWorkerError
        | DandelionError::InvalidSystemFuncName
        | DandelionError::MalformedSystemFuncArg(_)
        | DandelionError::InvalidSystemFuncArg(_)
        | DandelionError::SystemFuncResponseError
        | DandelionError::CalledSystemFuncParser
        | DandelionError::MemcachedError
        | DandelionError::RecordLockFailure
        | DandelionError::RecorderNotAvailable
        | DandelionError::FileError
        | DandelionError::UnauthorizedSyscall
        | DandelionError::SegmentationFault
        | DandelionError::OtherProctionError => false,
    }
}

impl PartialEq<DError> for DandelionError {
    fn eq(&self, other: &DError) -> bool {
        self.eq(&other.error)
    }
}

/// Construct an error from the given error
#[macro_export]
macro_rules! dandelion_err {
    ($error: expr) => {
        $crate::DError::new($error, core::file!(), core::line!(), core::column!())
    };
}

/// Construct an Err() with the given dandelion error
#[macro_export]
macro_rules! err_dandelion {
    ($error: expr) => {
        Err($crate::DError::new(
            $error,
            core::file!(),
            core::line!(),
            core::column!(),
        ))
    };
}

/// Tries to create a new instance of the given type with given capacity and returns a
/// `DandelionError::OutOfMemory` if it fails.
#[macro_export]
macro_rules! try_with_capacity {
    ($type:ident, $size:expr) => {{
        use dandelion_commons::{dandelion_err, DandelionError};
        let mut container = $type::new();
        container
            .try_reserve($size)
            .map(|_| container)
            .map_err(|_| dandelion_err!(DandelionError::OutOfMemory))
    }};
}

// Implement display to be compliant with core::error::Error
impl core::fmt::Display for DandelionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_fmt(format_args!("{:?}", self))
    }
}

impl core::fmt::Debug for DError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_fmt(format_args!(
            "{}:{}:{} {}",
            self.origin_file, self.origin_line, self.origin_column, self.error
        ))
    }
}

impl core::fmt::Display for DError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_fmt(format_args!("{:?}", self))
    }
}

impl std::error::Error for DandelionError {}
impl std::error::Error for DError {}

pub type DandelionResult<T> = std::result::Result<T, DError>;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DomainError {
    /// Config parameter does not match any expected option
    ConfigMissmatch,
    /// Error opening shared memory file
    SharedOpen,
    /// Error truncating shared memory
    SharedTrunc,
    /// Error mapping the requested amount
    Mapping,
    /// Domain has no space left
    ReachedCapacity,
    /// Cleaning of memory range has failed
    CleaningFailure,
    /// Impossible context size for the given context type
    InvalidMemorySize,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DispatcherError {
    /// dispatcher does not find a loader for this engine type
    MissingLoader,
    /// error from resulting from assumptions based on config passed to dispatcher
    ConfigError,
    /// dispatcher was asked to queue function it can't find
    UnavailableFunction,
    /// dispatcher was asked to add function to registry that is already present
    DuplicateFunction,
    /// function to register did not have metadata available
    MetaDataUnavailable,
    /// dispatcher encountered an issue when trasmitting data between tasks
    ChannelError,
    /// dispatcher found set to transfer that has no registered name
    SetMissmatch,
    /// dispatcher failed to combine two composition sets
    CompositionCombine,
    /// dispatcher found mistake when trying to find waiting functions
    DependencyError,
    /// dispatcher got invalid composition
    InvalidComposition,
    /// dispatcher got into an invalid system information state
    InvalidSytemInformation,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FrontendError {
    /// The frontend request failed due to invalid request
    InvalidRequest(String),
    /// The frontend request failed due to an internal error
    InternalError(String),
    /// Failed to get more frames from the connection
    FailledToGetFrames,
    /// Attemped to read bytes form stream to desiarialize but stream ran out
    StreamEnd,
    /// The stream was not formated according to the expected specification
    ViolatedSpec,
    /// The structure descibed does not cofrom with the expected message
    MalformedMessage,
}

/// Errors returned in the function registry
#[derive(Debug, Clone, PartialEq)]
pub enum FunctionRegistryError {
    /// Function alternative is already present in the registry
    DuplicateInsert(String),
    /// Function identifier is used for a different function type already
    TypeConflictInsert(String),
    /// Tried to insert a user function alternative in an existing system function
    InvalidSystemInsert(String),
    /// Tried to insert a system function alternative in an existing user function
    InvalidUserInsert(String),
    /// Did not find a function with the given function identifier
    UnknownFunction(String),
    /// Could not find the function alternative for the given function identifier and engine combination
    UnknownFunctionAlternative,
    /// The given function path could not be found
    BinaryNotFound,
    /// Failed to receive local loading result that was triggered by another function
    LocalLoadingReceive,
}

/// Errors related to function compositions
#[derive(Debug, Clone, PartialEq)]
pub enum CompositionError {
    /// Failed to parse composition.
    ParsingError,
    /// Composition identifier is already taken.
    DuplicateIdentifier(String),
    /// Composition declares a function that does not exist.
    InvalidFunctionDeclaration(String),
    /// Composition contains a function that was not declared.
    UnknownFunction(String),
    /// Composition contains an invalid function application.
    InvalidFunctionApplication(String),
    /// Function application uses undefined input set.
    UndefinedDataSet(String),
    /// Set indentifier is produced by multiple functions in a composition.
    DuplicateSetName(String),
    /// A set is joined a second time.
    InvalidSecondJoin(String),
    /// Set joins (non cross join) either an all/each sharding or an anyKeyed with a keyed sharding.
    InvalidJoinSharding(String),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum PromiseError {
    /// No promises left in promise buffer
    NoneAvailable,
    /// Default result, was never replaced
    Default,
    /// Dept was dropped without fulfilling it
    DroppedDebt,
    /// Promise result after taking it already
    TakenPromise,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum UserError {
    /// Set not declared optional is empty
    EmptyNonOptional,
    /// Function indicated it failed
    FunctionError(i32),
    /// Function output identfier not valid utf-8
    InvalidIdentifier,
    /// Function corrupted page tables stored inside function in KVM backend
    ManupulatedPageTables,
    /// Function tried to access memory it should not try to access
    SegmentationFault,
    /// Configured context is too small for execution,
    /// can happen in KVM zero copy, since each item takes up 2 as much virtual space
    SmallContext,
}

#[derive(Debug, Clone, PartialEq)]
pub enum MultinodeError {
    /// Failed to deserialize buffer
    DeserializationError(String),
    /// Failed to reach the remote node
    ConnectionFailed(String),
    /// The request was not sucessful
    RequestFailed(String),
    /// Configuration mismatch between the remote and local node
    ConfigError(String),
    /// Data received does not match the protocol, received unexpected message type
    ProtocolError(String),
    /// ???
    BufferGone,
    DataLost(String),
    NodeUnavailable(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lost_data_failed_connections_and_full_queue_are_system_errors() {
        assert!(is_system_error(&DandelionError::Multinode(
            MultinodeError::DataLost("gone".to_string())
        )));
        assert!(is_system_error(&DandelionError::Multinode(
            MultinodeError::ConnectionFailed("owner".to_string())
        )));
        assert!(is_system_error(&DandelionError::WorkQueueFull));
    }

    #[test]
    fn application_and_internal_errors_are_not_system_errors() {
        assert!(!is_system_error(&DandelionError::Multinode(
            MultinodeError::RequestFailed("function failed".to_string())
        )));
        assert!(!is_system_error(&DandelionError::SegmentationFault));
        assert!(!is_system_error(&DandelionError::OutOfMemory));
        assert!(!is_system_error(&DandelionError::SystemFuncResponseError));
        assert!(!is_system_error(&DandelionError::UserError(
            UserError::SegmentationFault
        )));
    }
}
