use crate::function_driver::{functions::Function, ComputeResource, Driver, EngineWorkQueue};
use dandelion_commons::DandelionResult;
use memory::context::{MemoryDomain, MemoryResource};
use std::{collections::BTreeMap, sync::Arc};
pub use strum::IntoEnumIterator;
pub use strum::{EnumCount, EnumIter};

/// Enum for all engine types that allows use in lookup structures
#[repr(u8)] // ensure that always safe to cast to usize
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, EnumCount, EnumIter)]
pub enum EngineType {
    System,
    #[cfg(feature = "cheri")]
    Cheri,
    #[cfg(feature = "mmu")]
    Process,
    #[cfg(feature = "kvm")]
    Kvm,
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Clone, Copy)]
pub enum DomainType {
    System,
    #[cfg(feature = "cheri")]
    Cheri,
    #[cfg(feature = "kvm")]
    Kvm,
    #[cfg(feature = "mmu")]
    Process,
}

impl EngineType {
    pub fn get_domain_type(&self) -> DomainType {
        match self {
            EngineType::System => DomainType::System,
            #[cfg(feature = "cheri")]
            EngineType::Cheri => DomainType::Cheri,
            #[cfg(feature = "mmu")]
            EngineType::Process => DomainType::Process,
            #[cfg(feature = "kvm")]
            EngineType::Kvm => DomainType::Kvm,
        }
    }

    pub fn start_engine(
        &self,
        resource: ComputeResource,
        queue: impl EngineWorkQueue + Clone + Send + 'static,
    ) -> DandelionResult<()> {
        match self {
            EngineType::System => crate::function_driver::system_driver::reqwest::ReqwestDriver {}
                .start_engine(resource, queue),
            #[cfg(feature = "cheri")]
            EngineType::Cheri => crate::function_driver::compute_driver::cheri::CheriDriver {}
                .start_engine(resource, queue),
            #[cfg(feature = "mmu")]
            EngineType::Process => crate::function_driver::compute_driver::mmu::MmuDriver {}
                .start_engine(resource, queue),
            #[cfg(feature = "kvm")]
            EngineType::Kvm => crate::function_driver::compute_driver::kvm::KvmDriver {}
                .start_engine(resource, queue),
        }
    }

    pub fn parse_function(
        &self,
        function_path: String,
        static_domain: &dyn memory::context::MemoryDomain,
    ) -> DandelionResult<Function> {
        match self {
            EngineType::System => crate::function_driver::system_driver::reqwest::ReqwestDriver {}
                .parse_function(function_path, static_domain),
            #[cfg(feature = "cheri")]
            EngineType::Cheri => crate::function_driver::compute_driver::cheri::CheriDriver {}
                .parse_function(function_path, static_domain),
            #[cfg(feature = "mmu")]
            EngineType::Process => crate::function_driver::compute_driver::mmu::MmuDriver {}
                .parse_function(function_path, static_domain),
            #[cfg(feature = "kvm")]
            EngineType::Kvm => crate::function_driver::compute_driver::kvm::KvmDriver {}
                .parse_function(function_path, static_domain),
        }
    }
}

pub fn get_available_domains(
    resources: BTreeMap<DomainType, MemoryResource>,
) -> Vec<Arc<Box<dyn MemoryDomain>>> {
    let mut default_resources = BTreeMap::from([
        (DomainType::System, MemoryResource::None),
        #[cfg(feature = "cheri")]
        (DomainType::Cheri, MemoryResource::Anonymous { size: 0 }),
        #[cfg(feature = "kvm")]
        (DomainType::Kvm, MemoryResource::Anonymous { size: 0 }),
        #[cfg(feature = "mmu")]
        (DomainType::Process, MemoryResource::Shared { size: 0 }),
    ]);
    for (dom, resource) in resources {
        default_resources.insert(dom, resource);
    }
    default_resources
        .into_iter()
        .map(|(dom_type, resource)| match dom_type {
            DomainType::System => {
                Arc::new(memory::context::system::SystemMemoryDomain::init(resource).unwrap())
            }
            #[cfg(feature = "cheri")]
            DomainType::Cheri => {
                Arc::new(memory::context::cheri::CheriMemoryDomain::init(resource).unwrap())
            }
            #[cfg(feature = "kvm")]
            DomainType::Kvm => {
                let has_memory = matches!(resource, MemoryResource::Anonymous { size } if size > 0);
                let domain: Arc<Box<dyn MemoryDomain>> =
                    Arc::new(memory::context::kvm::KvmMemoryDomain::init(resource).unwrap());
                if has_memory {
                    crate::function_driver::system_driver::set_io_body_domain(domain.clone());
                }
                domain
            }
            #[cfg(feature = "mmu")]
            DomainType::Process => {
                Arc::new(memory::context::mmu::MmuMemoryDomain::init(resource).unwrap())
            }
        })
        .collect()
}

pub fn create_engine_resource_map(
    compute_cores: Vec<ComputeResource>,
    communication_cores: Vec<ComputeResource>,
) -> BTreeMap<EngineType, Vec<ComputeResource>> {
    let mut pool_map: BTreeMap<EngineType, Vec<ComputeResource>> = BTreeMap::new();

    // compute engines
    #[cfg(feature = "mmu")]
    let engine_type = EngineType::Process;
    #[cfg(feature = "kvm")]
    let engine_type = EngineType::Kvm;
    #[cfg(feature = "cheri")]
    let engine_type = EngineType::Cheri;
    #[cfg(any(feature = "cheri", feature = "mmu", feature = "kvm"))]
    pool_map.insert(engine_type, compute_cores);

    // communication engines
    pool_map.insert(EngineType::System, communication_cores);

    pool_map
}
