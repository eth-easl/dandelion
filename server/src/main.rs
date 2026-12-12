use dandelion_server::config::{self, FuncMetadata, PreloadFunc};
use dispatcher::{dispatcher::Dispatcher, queue::WorkQueue, resource_pool::ResourcePool};
use log::{debug, error, info, warn};
use machine_interface::{
    composition::{
        get_remote_data_client, set_remote_data_client, AnyShardingMode, AnyShardingParams,
        LocalCompositionSet, RemoteData,
    },
    function_driver::{ComputeResource, Metadata},
    machine_config::{create_engine_resource_map, DomainType, EngineType},
    memory_domain::MemoryResource,
};
use multinode::data::ExportRegistry;
use nix::sched::CpuSet;
use std::{collections::BTreeMap, fs::read_to_string, sync::Arc};
use tokio::{
    runtime::Builder,
    spawn,
    sync::{mpsc, oneshot, watch},
};

#[cfg(feature = "at-least-once")]
mod async_invocation;
mod frontend;

async fn delete_service_loop(
    mut remote_data_deletion_receiver: mpsc::UnboundedReceiver<RemoteData>,
) {
    loop {
        if let Some(remote_data) = remote_data_deletion_receiver.recv().await {
            spawn(async move {
                match get_remote_data_client() {
                    Ok(client) => {
                        if let Err(err) = client.delete_remote_data(remote_data).await {
                            warn!("Failed to delete remote data: {}", err);
                        }
                    }
                    Err(err) => {
                        warn!("Failed to delete remote data: {}", err);
                    }
                };
            });
            continue;
        }
    }
}

async fn remote_queue_server(
    queue_port: u16,
    queue: WorkQueue,
    export_registry: ExportRegistry,
    remote_data_deletion_sender: mpsc::UnboundedSender<RemoteData>,
    io_disconnect_timeout: Option<std::time::Duration>,
) {
    // socket to listen to
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], queue_port));
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();

    loop {
        // wait for new connection to arrive
        let accept_result = listener.accept().await;
        if let Ok((socket, _address)) = accept_result {
            socket.set_nodelay(true).unwrap();
            socket.set_quickack(true).unwrap();
            enable_peer_failure_detection(&socket);
            spawn(multinode::client::remote_queue_server(
                socket,
                queue.clone(),
                export_registry.clone(),
                remote_data_deletion_sender.clone(),
                io_disconnect_timeout,
            ));
        } else {
            // TODO handle errors on incomming request
            continue;
        };
    }
}

#[cfg(feature = "at-least-once")]
fn enable_peer_failure_detection(socket: &tokio::net::TcpStream) {
    use std::time::Duration;
    let socket = socket2::SockRef::from(socket);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(Duration::from_secs(5))
        .with_interval(Duration::from_secs(2))
        .with_retries(3);
    if let Err(err) = socket.set_tcp_keepalive(&keepalive) {
        warn!("Failed to enable keepalive on node connection: {}", err);
    }
    // Keepalive only probes idle connections.
    if let Err(err) = socket.set_tcp_user_timeout(Some(Duration::from_secs(11))) {
        warn!("Failed to set user timeout on node connection: {}", err);
    }
}

#[cfg(not(feature = "at-least-once"))]
fn enable_peer_failure_detection(_socket: &tokio::net::TcpStream) {}

async fn remote_queue_client(
    remote_url: String,
    dispatcher: &'static Dispatcher,
    export_registry: ExportRegistry,
    queue: WorkQueue,
    reconnect_interval: std::time::Duration,
    graceful_shutdown_initiate: watch::Receiver<bool>,
    graceful_shotdown_complete: oneshot::Sender<()>,
    owner_frontend_url: Option<String>,
    function_cache_path: String,
) {
    loop {
        // Keep retrying to (re-)establish the connection to the master node so a transient
        // failure or a master restart does not permanently take this worker out of the cluster.
        let connection = match tokio::net::TcpStream::connect(&remote_url).await {
            Ok(connection) => connection,
            Err(err) => {
                if *graceful_shutdown_initiate.borrow() {
                    break;
                }
                debug!(
                    "Failed to connect to master node at {}: {}. Retrying in {:?}",
                    remote_url, err, reconnect_interval
                );
                tokio::time::sleep(reconnect_interval).await;
                continue;
            }
        };
        if let Err(err) = connection.set_nodelay(true) {
            warn!(
                "Failed to set nodelay on connection to master node: {}",
                err
            );
        }
        if let Err(err) = connection.set_quickack(true) {
            warn!(
                "Failed to set quickack on connection to master node: {}",
                err
            );
        }
        enable_peer_failure_detection(&connection);
        info!("Established connection to master node at {}", remote_url);

        let graceful_shutdown = multinode::client::remote_queue_client(
            connection,
            dispatcher,
            export_registry.clone(),
            queue.clone(),
            graceful_shutdown_initiate.clone(),
            owner_frontend_url.clone(),
            function_cache_path.clone(),
        )
        .await;

        if graceful_shutdown {
            info!("Remote client exited for graceful shutdown, await export registry being empty");
            export_registry.empty().await;
            break;
        } else {
            // The exit was not due to graceful shutdown, that means the connection was lost.
            // Drop all contexts we were holding for the master node, since it will no longer fetch or delete them.
            // Then retry connecting.
            info!(
                "Lost connection to master node at {}, retrying in {:?}",
                remote_url, reconnect_interval
            );
            // NOTE: we currently assume a centralized scheduler that owns the data. If this assumption
            //       changes we need to update this function to only clear the exported data belonging
            //       to this node.
            export_registry.clear_exported_data();
            tokio::time::sleep(reconnect_interval).await;
        }
    }
    graceful_shotdown_complete.send(()).unwrap();
}

fn main() {
    let default_warn_level = if cfg!(debug_assertions) {
        "debug"
    } else {
        "warn"
    };

    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or(default_warn_level))
        .init();

    // check if there is a configuration file
    let config = dandelion_server::config::DandelionConfig::get_config();
    info!("Loaded configuration:\n{:?}", config);
    #[cfg(feature = "at-least-once")]
    frontend::set_restart_policy(frontend::RestartPolicy {
        max_restart_attempts: config.async_max_restart_attempts,
        backoff_start: std::time::Duration::from_millis(config.async_retry_backoff_start_ms),
        backoff_max: std::time::Duration::from_millis(config.async_retry_backoff_max_ms),
    });

    // create globally available path to folder for data
    let folder_path: &'static str = Box::leak(config.folder_path.clone().into_boxed_str());
    #[cfg(feature = "at-least-once")]
    machine_interface::function_driver::system_driver::recovery_log::set_recovery_log_root(
        std::path::PathBuf::from(folder_path),
    )
    .expect("Should be able to initialize IO recovery log root");

    // set the reqwest engine concurrency limit if it is available
    machine_interface::function_driver::system_driver::reqwest::CONCURRENCY_LIMIT
        .set(config.io_concurrency)
        .unwrap();
    // set the limit for concurrent requests to the local data registry
    multinode::data::CONCURRENCY_LIMIT
        .set(config.get_data_concurrency())
        .unwrap();

    // find available resources
    let num_phyiscal_cores = u8::try_from(num_cpus::get_physical()).unwrap();
    let num_virt_cores = u8::try_from(num_cpus::get()).unwrap();
    if num_phyiscal_cores != num_virt_cores {
        warn!(
            "Hyperthreading might be enabled detected {} logical and {} physical cores",
            num_virt_cores, num_phyiscal_cores
        );
    }

    let resource_conversion = |core_index| ComputeResource::CPU(core_index);

    // set the max sys core number
    let max_sys_cores = config.get_max_sys_cores();
    machine_interface::async_runtime::MAX_SYS_CORES
        .set(max_sys_cores)
        .unwrap();
    let communication_cores = (0..max_sys_cores)
        .map(|core_id| resource_conversion(core_id as u8))
        .collect();
    // set the min sys core set
    let min_sys_cores = config.get_min_sys_cores();
    let mut core_set = CpuSet::new();
    for core in 0..min_sys_cores {
        core_set.set(core).unwrap();
    }
    machine_interface::async_runtime::MIN_SYS_CORESET
        .set(core_set)
        .unwrap();
    // get the async runtime which uses the values set above for initialization
    let system_runtime = &machine_interface::async_runtime::GLOBAL_RUNTIME;

    let compute_cores = config
        .get_computation_cores()
        .into_iter()
        .map(resource_conversion)
        .collect();

    println!("core allocation:");
    println!("minimum system cores {}", min_sys_cores);
    println!("maximum system cores {}", max_sys_cores);
    println!("compute cores: {:?}", compute_cores);

    // set up dispatcher configuration basics
    let pool_map = create_engine_resource_map(compute_cores, communication_cores);
    let resource_pool = ResourcePool {
        engine_pool: futures::lock::Mutex::new(pool_map),
    };

    // get RAM size
    // TODO: open question on how to split between engines or if we unify somehow and have one
    // underlying pool.
    let max_ram = read_to_string("/proc/meminfo")
        .unwrap()
        .lines()
        .find_map(|line| {
            line.strip_prefix("MemTotal:")
                .and_then(|line| line.strip_suffix("kB"))
                .map(|line| line.trim().parse::<usize>())
        })
        .unwrap()
        .unwrap()
        * 1024
        * config.virtual_max_ram_multiplier;

    let memory_pool = match config.test_mode {
        Some(dandelion_server::config::TestMode::NoEngine) => BTreeMap::new(),
        Some(_) | None => BTreeMap::from([
            #[cfg(feature = "cheri")]
            (
                DomainType::Cheri,
                MemoryResource::Anonymous { size: max_ram },
            ),
            #[cfg(feature = "kvm")]
            (DomainType::Kvm, MemoryResource::Anonymous { size: max_ram }),
            #[cfg(feature = "mmu")]
            (
                DomainType::Process,
                MemoryResource::Shared { size: max_ram },
            ),
        ]),
    };

    let work_queue = WorkQueue::init();

    // define the any sharding mode
    info!("Using any sharding mode: {:?}", config.any_sharding_mode);
    let any_sharding_mode = match config.any_sharding_mode {
        config::AnyShardingMode::MaxSharding => AnyShardingMode::MaxSharding,
        config::AnyShardingMode::FixedSharding(n) => AnyShardingMode::FixedSharding(n),
        config::AnyShardingMode::AutoSharding(n) => {
            AnyShardingMode::AutoSharding(AnyShardingParams {
                sys_info: work_queue.system_info.clone(),
                offload_const: n,
            })
        }
    };

    let dispatcher = Box::leak(Box::new(
        Dispatcher::init(
            resource_pool,
            memory_pool,
            work_queue.clone(),
            any_sharding_mode,
        )
        .expect("Should be able to start dispatcher"),
    ));
    #[cfg(feature = "at-least-once")]
    {
        let registry_snapshot_path =
            std::path::PathBuf::from(folder_path).join("registry_snapshot.json");
        let (restored_functions, restored_compositions) = dispatcher
            .load_or_enable_registry_persistence(registry_snapshot_path.clone())
            .expect("Should be able to initialize registry persistence");
        debug!(
            "Registry persistence ready at {} (restored {} functions, {} compositions)",
            registry_snapshot_path.display(),
            restored_functions,
            restored_compositions
        );
    }

    // register preload functions
    let (preload_functions, preload_compositions) = config.get_preload_functions();
    debug!(
        "Preloading {} functions and {} compositions",
        preload_functions.len(),
        preload_compositions.len()
    );
    if !preload_functions.is_empty() {
        Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                for pf in preload_functions.into_iter() {
                    let PreloadFunc {
                        name,
                        engine_type_id,
                        metadata:
                            FuncMetadata {
                                input_sets,
                                output_sets,
                                min_set_bytes,
                            },
                        ctx_size,
                        bin_path,
                    } = pf;
                    debug!("Inserting preload function: {}", name);
                    let engine_type = match engine_type_id.to_lowercase().as_str() {
                        #[cfg(feature = "mmu")]
                        "process" => EngineType::Process,
                        #[cfg(feature = "kvm")]
                        "kvm" => EngineType::Kvm,
                        #[cfg(feature = "cheri")]
                        "cheri" => EngineType::Cheri,
                        _ => {
                            error!(
                                "Failed to preload function {}: Unkown engine type string {}",
                                name, engine_type_id
                            );
                            continue;
                        }
                    };

                    let input_sets: Vec<(String, Option<LocalCompositionSet>)> =
                        input_sets.into_iter().map(|s| (s, None)).collect();
                    let metadata = Metadata {
                        input_sets,
                        output_sets,
                        min_set_bytes,
                    };
                    match dispatcher.insert_function(
                        name.clone(),
                        engine_type,
                        ctx_size,
                        bin_path.clone(),
                        metadata,
                    ) {
                        Err(err) => warn!("Failed to preload function {}: {}", name, err),
                        Ok(_) => info!("Inserted preload function {}", name),
                    }
                }
            });
    }
    if !preload_compositions.is_empty() {
        Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                for preload_composition in preload_compositions.into_iter() {
                    match dispatcher.insert_compositions(preload_composition) {
                        Err(err) => warn!("Failed to preload composition {}", err),
                        Ok(()) => info!("Inserted preload composition"),
                    }
                }
            });
    }

    // TODO would be nice to just print server ready with all enabled features if that would be possible
    print!("Server start with features:");
    #[cfg(feature = "cheri")]
    print!(" cheri");
    #[cfg(feature = "mmu")]
    print!(" mmu");
    #[cfg(feature = "kvm")]
    print!(" kvm");
    #[cfg(feature = "timestamp")]
    print!(" timestamp");
    #[cfg(all(
        feature = "at-least-once",
        not(feature = "checkpointed-at-least-once"),
        not(feature = "exactly-once")
    ))]
    print!(" at-least-once");
    #[cfg(all(feature = "checkpointed-at-least-once", not(feature = "exactly-once")))]
    print!(" checkpointed-at-least-once");
    #[cfg(feature = "exactly-once")]
    print!(" exactly-once");
    println!();

    #[cfg(feature = "at-least-once")]
    let recoverable_runs = system_runtime
        .block_on(async_invocation::list_recoverable_invocations())
        .expect("Should be able to load recoverable invocations");

    let client_shutdown_option = if let Some(multinode_settings) =
        multinode::config::MultinodeConfig::load(config.multinode_config.as_deref())
    {
        let node_id = config.node_id;
        #[cfg(feature = "at-least-once")]
        let export_registry = system_runtime
            .block_on(ExportRegistry::with_durable_storage(
                node_id,
                std::path::PathBuf::from(folder_path).join("durable_exports"),
            ))
            .expect("Should be able to initialize durable export storage");
        #[cfg(not(feature = "at-least-once"))]
        let export_registry = ExportRegistry::new(node_id);

        let data_server_urls = multinode_settings.data_server_urls();
        #[cfg(feature = "exactly-once")]
        if multinode_settings.queue_server.node_id == node_id && !recoverable_runs.is_empty() {
            export_registry.prepare_io_recovery(
                data_server_urls
                    .keys()
                    .copied()
                    .filter(|worker| *worker != node_id),
                recoverable_runs.iter().map(|run| run.run_id),
            );
            if config.multinode_io_disconnect_timeout_ms > 0 {
                let timeout =
                    std::time::Duration::from_millis(config.multinode_io_disconnect_timeout_ms);
                let registry = export_registry.clone();
                system_runtime.spawn(async move {
                    registry.finish_io_recovery_on_timeout(timeout).await;
                });
            }
        }
        let data_server_address = data_server_urls
            .get(&node_id)
            .unwrap_or_else(|| panic!("No data server entry for node {}", node_id));
        let data_server_port = multinode::config::data_server_port(data_server_address)
            .unwrap_or_else(|err| {
                panic!("Invalid data server entry for node {}: {}", node_id, err)
            });
        system_runtime.spawn(multinode::data::service_loop(
            data_server_port,
            export_registry.clone(),
        ));
        set_remote_data_client(Arc::new(multinode::data::HttpRemoteDataClient::new(
            data_server_urls,
            export_registry.clone(),
        )));

        let client_shutdown_option = if multinode_settings.queue_server.node_id == node_id {
            let (remote_data_deletion_sender, remote_data_deletion_receiver) =
                mpsc::unbounded_channel();
            system_runtime.spawn(delete_service_loop(remote_data_deletion_receiver));

            let queue_server_port =
                multinode::config::queue_server_port(&multinode_settings.queue_server.url)
                    .unwrap_or_else(|err| panic!("Invalid queue server entry: {}", err));
            // listen for other nodes trying to poll from local work queue
            system_runtime.spawn(remote_queue_server(
                queue_server_port,
                work_queue,
                export_registry.clone(),
                remote_data_deletion_sender.clone(),
                (config.multinode_io_disconnect_timeout_ms > 0).then(|| {
                    std::time::Duration::from_millis(config.multinode_io_disconnect_timeout_ms)
                }),
            ));
            None
        } else {
            // start a thread to check if we should be checking remote queues
            let (shutdown_sender, shutdown_receiver) = watch::channel(false);
            let (completion_sender, completion_receiver) = oneshot::channel();
            let registry_clone = export_registry.clone();
            system_runtime.spawn(remote_queue_client(
                multinode::config::tcp_address(&multinode_settings.queue_server.url),
                dispatcher,
                registry_clone,
                work_queue,
                std::time::Duration::from_millis(config.multinode_reconnect_interval_ms),
                shutdown_receiver,
                completion_sender,
                multinode_settings.queue_server.frontend_url.clone(),
                folder_path.to_string(),
            ));
            Some((shutdown_sender, completion_receiver))
        };

        client_shutdown_option
    } else {
        None
    };

    // Recoverable I/O also needs durable exports on a standalone node.
    #[cfg(feature = "at-least-once")]
    if get_remote_data_client().is_err() {
        let export_registry = system_runtime
            .block_on(ExportRegistry::with_durable_storage(
                config.node_id,
                std::path::PathBuf::from(folder_path).join("durable_exports"),
            ))
            .expect("Should be able to initialize standalone durable export storage");
        set_remote_data_client(Arc::new(multinode::data::HttpRemoteDataClient::new(
            BTreeMap::new(),
            export_registry,
        )));
    }

    #[cfg(feature = "at-least-once")]
    {
        system_runtime.spawn(async {
            // cleanup old Remote data exports on startup
            if let Err(err) = frontend::release_terminal_invocation_exports().await {
                warn!("Terminal invocation export cleanup sweep failed: {}", err);
            }
        });
    }
    #[cfg(feature = "at-least-once")]
    system_runtime
        .block_on(frontend::resume_recoverable_invocations(
            dispatcher,
            recoverable_runs,
        ))
        .expect("Should be able to resume recoverable invocations");

    // Run this server for... forever... unless I receive a signal!
    system_runtime.block_on(frontend::service_loop(
        dispatcher,
        folder_path,
        config.port,
        client_shutdown_option,
    ));

    #[cfg(feature = "at-least-once")]
    {
        debug!(
            "Preserving registry folder {} because async recovery is compiled in",
            folder_path
        );
    }
    // clean up folder in tmp that is used for function storage
    #[cfg(not(feature = "at-least-once"))]
    {
        let removal_error = std::fs::remove_dir_all(folder_path);
        if let Err(err) = removal_error {
            warn!("Removing function folder failed with: {}", err);
        }
    }
    // clean up folder with shared files in case the context backed by shared files left some behind
    for shm_file in std::fs::read_dir("/dev/shm/").unwrap().flatten() {
        if shm_file
            .file_name()
            .into_string()
            .unwrap()
            .starts_with("shm_")
        {
            warn!(
                "Found left over shared memory file: {:?}",
                shm_file.file_name()
            );
            if std::fs::remove_file(shm_file.path()).is_err() {
                warn!("Failed to remove shared memory file {:?}", shm_file.path());
            }
        }
    }
}
