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
    /// Error while parsing a composition.
    Parsing(String),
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
    /// tried to get a local reference from a non-local data item
    NonLocalDeref,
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

impl DError {
    /// The human readable message of the contained error, without origin information.
    pub fn message(&self) -> String {
        self.error.message()
    }
}

impl DandelionError {
    /// The human readable message of the error. For variants carrying a message this is only the
    /// inner message, otherwise the debug representation of the variant.
    pub fn message(&self) -> String {
        match self {
            DandelionError::Composition(err) => err.message(),
            DandelionError::FunctionRegistry(err) => err.message(),
            DandelionError::Parsing(msg)
            | DandelionError::MalformedSystemFuncArg(msg)
            | DandelionError::InvalidSystemFuncArg(msg) => msg.clone(),
            _ => format!("{:?}", self),
        }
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
    /// The registration of a metafunction is inconsistent with its input sets
    InvalidMetaInsert(String),
    /// The composition returned by the planner of a metafunction cannot be run in its place
    InvalidPlan(String),
    /// A metafunction was invoked other than by a metafunction application in a composition
    InvalidMetaInvocation(String),
    /// A metafunction application is nested deeper in plans than the platform allows
    MetaRecursionLimit(String),
}

impl FunctionRegistryError {
    /// The inner message of the error, or the debug representation for variants without one.
    pub fn message(&self) -> String {
        match self {
            FunctionRegistryError::DuplicateInsert(msg)
            | FunctionRegistryError::TypeConflictInsert(msg)
            | FunctionRegistryError::InvalidSystemInsert(msg)
            | FunctionRegistryError::InvalidUserInsert(msg)
            | FunctionRegistryError::UnknownFunction(msg)
            | FunctionRegistryError::InvalidMetaInsert(msg)
            | FunctionRegistryError::InvalidPlan(msg)
            | FunctionRegistryError::InvalidMetaInvocation(msg)
            | FunctionRegistryError::MetaRecursionLimit(msg) => msg.clone(),
            _ => format!("{:?}", self),
        }
    }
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
    /// A function in the composition (transitively) consumes one of its own outputs.
    CyclicComposition(String),
}

impl CompositionError {
    /// The inner message of the error, or the debug representation for variants without one.
    pub fn message(&self) -> String {
        match self {
            CompositionError::ParsingError => format!("{:?}", self),
            CompositionError::DuplicateIdentifier(msg)
            | CompositionError::InvalidFunctionDeclaration(msg)
            | CompositionError::UnknownFunction(msg)
            | CompositionError::InvalidFunctionApplication(msg)
            | CompositionError::UndefinedDataSet(msg)
            | CompositionError::DuplicateSetName(msg)
            | CompositionError::InvalidSecondJoin(msg)
            | CompositionError::InvalidJoinSharding(msg)
            | CompositionError::CyclicComposition(msg) => msg.clone(),
        }
    }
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
    /// Function was built against an incompatible version of the platform interface (SDK)
    AbiVersionMismatch { expected: u32, found: u32 },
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
}
