use core::fmt;
use std::{env, fs::File, path::Path, str::FromStr};

use clap::Parser;
use log::{error, warn};

const DEFAULT_CONFIG_PATH: &str = "./dandelion.config";
#[cfg(feature = "at-least-once")]
const DEFAULT_FOLDER_PATH: &str = "./.dandelion_recovery";
#[cfg(not(feature = "at-least-once"))]
const DEFAULT_FOLDER_PATH: &str = "/tmp/dandelion_server";
const DEFAULT_PORT: u16 = 8080;
const DEFAULT_TIMESTAMP_COUNT: usize = 1000;
const DEFAULT_MIN_SYS_CORES: usize = 1;
const DEFAULT_VIRTUAL_MAX_RAM_MULTIPLIER: usize = 2;
const DEFAULT_MULTINODE_RECONNECT_INTERVAL: u64 = 1000;
const DEFAULT_MULTINODE_IO_DISCONNECT_TIMEOUT: u64 = 10000;
const DEFAULT_ASYNC_MAX_RESTART_ATTEMPTS: u32 = 10;
const DEFAULT_ASYNC_RETRY_BACKOFF_START: u64 = 1000;
const DEFAULT_ASYNC_RETRY_BACKOFF_MAX: u64 = 60000;
use machine_interface::composition::DEFAULT_AUTOSHARDING_OFFLOAD_CONST;
use machine_interface::function_driver::system_driver::reqwest::DEFAULT_CONCURRENCY_LIMIT;

fn default_async_max_restart_attempts() -> u32 {
    DEFAULT_ASYNC_MAX_RESTART_ATTEMPTS
}

fn default_async_retry_backoff_start_ms() -> u64 {
    DEFAULT_ASYNC_RETRY_BACKOFF_START
}

fn default_async_retry_backoff_max_ms() -> u64 {
    DEFAULT_ASYNC_RETRY_BACKOFF_MAX
}

/// Expand a leading `~` (or `~/...`) in a path to the current user's home directory,
/// same as a shell would. Paths that don't start with `~` are returned unchanged.
fn expand_tilde(path: &str) -> String {
    let Some(home) = env::var_os("HOME") else {
        return path.to_string();
    };
    let home = home.to_string_lossy();
    if path == "~" {
        home.into_owned()
    } else if let Some(rest) = path.strip_prefix("~/") {
        format!("{}/{}", home.trim_end_matches('/'), rest)
    } else {
        path.to_string()
    }
}

#[derive(serde::Deserialize, Debug)]
pub struct PreloadFunc {
    #[serde(rename = "name")]
    pub name: String,
    #[serde(rename = "engineType")]
    pub engine_type_id: String,
    #[serde(rename = "ctxSize")]
    pub ctx_size: usize,
    #[serde(rename = "binaryPath")]
    pub bin_path: String,
    #[serde(rename = "metadata")]
    pub metadata: FuncMetadata,
}

#[derive(serde::Deserialize, Debug)]
struct PreloadFile {
    functions: Vec<PreloadFunc>,
    compositions: Vec<String>,
}

#[derive(serde::Deserialize, Debug)]
pub struct FuncMetadata {
    #[serde(rename = "inputSets")]
    pub input_sets: Vec<String>,
    #[serde(rename = "outputSets")]
    pub output_sets: Vec<String>,
    #[serde(rename = "minSetBytes", default)]
    pub min_set_bytes: Vec<usize>,
}

#[derive(Clone, Copy, serde::Deserialize, Debug, clap::ValueEnum)]
pub enum TestMode {
    SingleCore,
    NoCompute,
    NoEngine,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum AnyShardingMode {
    MaxSharding,
    FixedSharding(usize),
    AutoSharding(usize),
}

impl Default for AnyShardingMode {
    fn default() -> Self {
        Self::AutoSharding(DEFAULT_AUTOSHARDING_OFFLOAD_CONST)
    }
}

impl FromStr for AnyShardingMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "max" => Ok(Self::MaxSharding),
            s => {
                if s.starts_with("fixed:") {
                    let parts: Vec<&str> = s.split(':').collect();
                    let num = parts
                        .get(1)
                        .and_then(|val| val.parse::<usize>().ok())
                        .ok_or_else(|| {
                            "Invalid number for fixed sharding (e.g., 'fixed:4')".to_string()
                        })?;
                    Ok(Self::FixedSharding(num))
                } else if s.starts_with("auto:") {
                    let parts: Vec<&str> = s.split(':').collect();
                    let num = parts
                        .get(1)
                        .and_then(|val| val.parse::<usize>().ok())
                        .ok_or_else(|| {
                            "Invalid number for auto sharding (e.g., 'auto:2')".to_string()
                        })?;
                    Ok(Self::AutoSharding(num))
                } else {
                    Err(format!("Unknown AnyShardingMode {}", s))
                }
            }
        }
    }
}

impl fmt::Display for AnyShardingMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MaxSharding => write!(f, "max"),
            Self::AutoSharding(n) => write!(f, "auto:{}", n),
            Self::FixedSharding(n) => write!(f, "fixed:{}", n),
        }
    }
}

impl TryFrom<String> for AnyShardingMode {
    type Error = String;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        Self::from_str(&s)
    }
}

impl From<AnyShardingMode> for String {
    fn from(mode: AnyShardingMode) -> Self {
        mode.to_string()
    }
}

#[derive(serde::Deserialize, Parser, Debug)]
pub struct DandelionConfig {
    #[arg(long, env, default_value_t = String::from(DEFAULT_CONFIG_PATH))]
    #[serde(default)]
    pub config_path: String,

    // general configuration parameters
    #[arg(long, env, default_value_t = DEFAULT_PORT)]
    #[serde(default)]
    pub port: u16,
    #[arg(long, env)]
    pub total_cores: Option<usize>,
    /// Minimum number of cores to keep reserved for system tasks (includes IO).
    #[arg(long, env, default_value_t = DEFAULT_MIN_SYS_CORES)]
    #[serde(default)]
    pub min_sys_cores: usize,
    #[arg(long, env)]
    /// Maximum number of cores to use for system tasks (including IO), when not set get set to the same as the mimium.
    pub max_sys_cores: Option<usize>,
    /// Number of concurrent IO requests to run per system core
    #[arg(long, env, default_value_t = DEFAULT_CONCURRENCY_LIMIT)]
    #[serde(default)]
    pub io_concurrency: usize,
    #[arg(long, env)]
    #[serde(default)]
    pub data_concurrency: Option<usize>,
    #[arg(long, env, default_value_t = DEFAULT_TIMESTAMP_COUNT)]
    #[serde(default)]
    pub timestamp_count: usize,
    #[arg(long, env, default_value_t = DEFAULT_VIRTUAL_MAX_RAM_MULTIPLIER)]
    #[serde(default)]
    pub virtual_max_ram_multiplier: usize,
    #[arg(long, env, default_value_t = AnyShardingMode::AutoSharding(DEFAULT_AUTOSHARDING_OFFLOAD_CONST))]
    #[serde(default)]
    pub any_sharding_mode: AnyShardingMode,

    // (optional) preload config
    #[arg(long, env, default_value = "")]
    #[serde(default)]
    pub bin_preload_path: String,

    /// Folder for dandelion to use to store data
    #[arg(long, env, default_value_t = String::from(DEFAULT_FOLDER_PATH))]
    #[serde(default)]
    pub folder_path: String,

    /// Static identifier for this Dandelion node
    #[arg(long, env, default_value_t = 0)]
    #[serde(default)]
    pub node_id: u64,

    /// JSON config describing multinode data servers and queue server
    #[arg(long, env)]
    #[serde(default)]
    pub multinode_config: Option<String>,

    /// Multinode: how long to wait between attempts to (re-)connect to the master node.
    #[arg(long, env, default_value_t = DEFAULT_MULTINODE_RECONNECT_INTERVAL)]
    #[serde(default)]
    pub multinode_reconnect_interval_ms: u64,

    /// Multinode: how long the owner waits for worker reconnection or journal replay before retrying unresolved I/O.
    /// 0 waits for reconnection and replay without a time limit.
    #[arg(long, env, default_value_t = DEFAULT_MULTINODE_IO_DISCONNECT_TIMEOUT)]
    #[serde(default)]
    pub multinode_io_disconnect_timeout_ms: u64,

    /// Async invocations: how often a run is restarted after a system error before it is recorded as failed.
    #[arg(long, env, default_value_t = DEFAULT_ASYNC_MAX_RESTART_ATTEMPTS)]
    #[serde(default = "default_async_max_restart_attempts")]
    pub async_max_restart_attempts: u32,

    /// Async invocations: initial delay before a restart or persist retry, doubled on every attempt.
    #[arg(long, env, default_value_t = DEFAULT_ASYNC_RETRY_BACKOFF_START)]
    #[serde(default = "default_async_retry_backoff_start_ms")]
    pub async_retry_backoff_start_ms: u64,

    /// Async invocations: upper bound for the restart and persist retry delay.
    #[arg(long, env, default_value_t = DEFAULT_ASYNC_RETRY_BACKOFF_MAX)]
    #[serde(default = "default_async_retry_backoff_max_ms")]
    pub async_retry_backoff_max_ms: u64,

    /// Special modes for testing
    #[arg(long, env, value_enum)]
    #[serde(default)]
    pub test_mode: Option<TestMode>,
}

impl DandelionConfig {
    /// Merge config generated from args into config read from serde, overwrite serde with non args value.
    /// If both serde and args give default values use the one from args
    fn merge_serde_into_args(&mut self, mut serde_config: Self) {
        let default: Self = serde_json::from_slice("{}".as_bytes())
            .expect("Should have default values for all values in config");

        // define merging macros
        macro_rules! merge {
            ($field:ident, $default:expr) => {
                if self.$field == $default && serde_config.$field != default.$field {
                    self.$field = serde_config.$field;
                }
            };
        }
        macro_rules! merge_clone {
            ($field:ident, $default:expr) => {
                if self.$field == $default && serde_config.$field != default.$field {
                    self.$field = serde_config.$field.clone();
                }
            };
        }
        macro_rules! merge_option {
            ($field:ident) => {
                if let Some(serde_val) = serde_config.$field.take() {
                    self.$field.get_or_insert(serde_val);
                }
            };
        }

        // merge serde config into args config
        // -> any args defaults are overwritten by serde non-default values
        // NOTE: config path is no further useful an can be ignored
        merge!(port, DEFAULT_PORT);
        merge_option!(test_mode);
        merge_option!(total_cores);
        merge!(min_sys_cores, DEFAULT_MIN_SYS_CORES);
        merge_option!(max_sys_cores);
        merge!(io_concurrency, DEFAULT_CONCURRENCY_LIMIT);
        merge_option!(data_concurrency);
        merge!(timestamp_count, DEFAULT_TIMESTAMP_COUNT);
        merge!(
            virtual_max_ram_multiplier,
            DEFAULT_VIRTUAL_MAX_RAM_MULTIPLIER
        );
        merge!(
            any_sharding_mode,
            AnyShardingMode::AutoSharding(DEFAULT_AUTOSHARDING_OFFLOAD_CONST)
        );
        merge_clone!(bin_preload_path, String::from(""));
        merge_clone!(folder_path, String::from(DEFAULT_FOLDER_PATH));
        merge!(node_id, 0);
        merge_option!(multinode_config);
        merge!(
            multinode_reconnect_interval_ms,
            DEFAULT_MULTINODE_RECONNECT_INTERVAL
        );
        merge!(
            multinode_io_disconnect_timeout_ms,
            DEFAULT_MULTINODE_IO_DISCONNECT_TIMEOUT
        );
        merge!(
            async_max_restart_attempts,
            DEFAULT_ASYNC_MAX_RESTART_ATTEMPTS
        );
        merge!(
            async_retry_backoff_start_ms,
            DEFAULT_ASYNC_RETRY_BACKOFF_START
        );
        merge!(async_retry_backoff_max_ms, DEFAULT_ASYNC_RETRY_BACKOFF_MAX);
    }

    /// Get the config from the arguments, environment and possibly config file
    pub fn get_config() -> Self {
        // parse arguments from the command line and environent first
        let mut cli_config: DandelionConfig = DandelionConfig::parse();

        // if a config path is given -> read + parse it and merge into args config
        if !cli_config.config_path.is_empty() {
            let config_path = expand_tilde(&cli_config.config_path);
            match File::open(Path::new(&config_path)) {
                Err(err) => warn!("Could not load config file {}: {}", config_path, err),
                Ok(config_file) => match serde_json::from_reader(config_file) {
                    Ok(file_config) => cli_config.merge_serde_into_args(file_config),
                    Err(err) => warn!("Could not load config file: {}", err),
                },
            };
        }

        // expand `~` in any configuration parameters that are file system paths
        cli_config.bin_preload_path = expand_tilde(&cli_config.bin_preload_path);
        cli_config.folder_path = expand_tilde(&cli_config.folder_path);
        cli_config.multinode_config = cli_config.multinode_config.as_deref().map(expand_tilde);

        cli_config
            .total_cores
            .get_or_insert(num_cpus::get_physical());
        cli_config
    }

    pub fn get_min_sys_cores(&self) -> usize {
        assert!(self.total_cores.unwrap() >= self.min_sys_cores);
        self.min_sys_cores
    }

    pub fn get_max_sys_cores(&self) -> usize {
        let max_io_cores = self.max_sys_cores.unwrap_or(self.min_sys_cores);
        assert!(self.total_cores.unwrap() >= max_io_cores);
        assert!(max_io_cores >= self.min_sys_cores);
        max_io_cores
    }

    /// TODO depricate as we move to dynamic allocation
    pub fn get_computation_cores(&self) -> Vec<u8> {
        let core_vec = if let Some(test_mode) = &self.test_mode {
            return match test_mode {
                TestMode::SingleCore => vec![0],
                TestMode::NoCompute => vec![],
                TestMode::NoEngine => vec![],
            };
        } else {
            let max_core = self
                .total_cores
                .expect("total_cores should be set after init");
            // 1 other core for dispatcher is fixed
            let other_cores = self.get_max_sys_cores();
            assert!(
                max_core > other_cores,
                "No cores for engines left, total cores {}, sys cores {}",
                max_core,
                other_cores
            );
            (other_cores as u8..max_core as u8).collect()
        };
        core_vec
    }

    pub fn get_preload_functions(&self) -> (Vec<PreloadFunc>, Vec<String>) {
        let default_value = (vec![], vec![]);
        if self.bin_preload_path.is_empty() {
            return default_value;
        }

        // read + parse json file
        let reader = match File::open(Path::new(&self.bin_preload_path)) {
            Err(err) => {
                error!("Failed to read preload json file: {}", err);
                return default_value;
            }
            Ok(f) => f,
        };
        let PreloadFile {
            mut functions,
            compositions,
        } = match serde_json::from_reader(reader) {
            Err(err) => {
                error!("Failed to read preload json file: {}", err);
                return default_value;
            }
            Ok(json) => json,
        };
        for func in functions.iter_mut() {
            func.bin_path = expand_tilde(&func.bin_path);
        }

        // sanity checks
        if !functions.iter().all(|pf| {
            let valid = !pf.name.is_empty()
                && pf.ctx_size > 0
                && !pf.engine_type_id.is_empty()
                && !pf.bin_path.is_empty();
            if !valid {
                warn!(
                    "Ignoring preload function {}: Does not match specification!",
                    pf.name
                )
            };
            valid
        }) || !compositions.iter().all(|composition| {
            let valid = !composition.is_empty();
            if !valid {
                warn!("Ignoring empty composition preload!");
            }
            valid
        }) {
            return default_value;
        }
        (functions, compositions)
    }

    pub fn get_data_concurrency(&self) -> usize {
        match self.data_concurrency {
            Some(limit) => limit,
            None => self.get_min_sys_cores(),
        }
    }
}
