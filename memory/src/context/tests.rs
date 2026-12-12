use crate::context::{
    transfer_data_item, transfer_memory, Context, ContextTrait, ContextType, MemoryDomain,
    MemoryResource,
};
use crate::context::{ContextDataItem, ContextDataSet};
use dandelion_commons::{DError, DandelionError, DandelionResult, DomainError};
use std::sync::Arc;

#[cfg(any(feature = "cheri", feature = "kvm", feature = "mmu"))]
use crate::context::system::SystemMemoryDomain;

// produces binary pattern 0b0101_01010 or 0x55
const BYTEPATTERN: u8 = 85;

/// Test whether a context can be acquired, and panics if the success
/// does not match `expect_success`.
fn try_acquire<D: MemoryDomain>(
    arg: MemoryResource,
    acquisition_size: usize,
    expect_success: bool,
) {
    let init_result = D::init(arg);
    let domain = init_result.expect("should have initialized memory domain");
    let context_result = domain.acquire_context(acquisition_size);
    if expect_success {
        if !context_result.is_ok() {
            panic!(
                "Got okay for allocating context with size {}",
                acquisition_size
            );
        }
    } else {
        if let Err(composition_error) = context_result {
            match composition_error.error {
                DandelionError::OutOfMemory
                | DandelionError::DomainError(DomainError::InvalidMemorySize)
                | DandelionError::MemoryAllocationError => (),
                err => panic!(
                    "Encountered unexpected error when acquireing context: {:?}",
                    err
                ),
            }
        } else {
            panic!(
                "Encountered unexpected error when acquireing context: {:?}",
                context_result.unwrap_err()
            );
        }
    }
}

/// Acquire a context with a given size and return it. Will panic if the
/// context cannot be acquired.
fn acquire<D: MemoryDomain>(arg: MemoryResource, size: usize) -> Context {
    let domain = init_domain::<D>(arg);
    domain
        .acquire_context(size)
        .expect("Context should be allocatable")
}

fn init_domain<D: MemoryDomain>(arg: MemoryResource) -> Box<dyn MemoryDomain> {
    let init_result = D::init(arg);
    init_result.expect("memory domain should have been initialized")
}

fn write(ctx: &mut Context, offset: usize, size: usize, expect_success: bool) {
    let write_error = ctx.write(offset, &vec![BYTEPATTERN; size]);
    match (expect_success, write_error) {
        (
            false,
            Err(DError {
                error: DandelionError::InvalidWrite,
                ..
            }),
        )
        | (true, Ok(())) => (),
        (false, Ok(())) => panic!("Unexpected write success"),
        (_, Err(err)) => panic!("Unexpected write error: {:?}", err),
    }
}

fn read(ctx: &mut Context, offset: usize, size: usize, expect_success: bool) {
    ctx.write(0, &vec![BYTEPATTERN; ctx.size])
        .expect("Writing should succeed");
    let mut read_buffer = vec![0; size];
    let read_error = ctx.read(offset, &mut read_buffer);
    match (expect_success, read_error) {
        (true, Ok(())) => assert_eq!(vec![BYTEPATTERN; size], read_buffer),
        (false, Ok(())) => panic!("Unexpected ok from read that should fail with context size: {}, read offset: {}, read size: {}", ctx.size, offset, size),
        (false, Err(DError {error:DandelionError::InvalidRead, ..})) => (),
        (_, Err(err)) => panic!("Unexpected error while reading: {:?}", err),
    }
}

#[cfg(any(feature = "cheri", feature = "kvm", feature = "mmu"))]
fn read_system_context(
    system_ctx: &mut Context,
    base_ctx: Context,
    offset: usize,
    size: usize,
    expect_success: bool,
) {
    let _ = transfer_memory(system_ctx, &Arc::from(base_ctx), 0, 0, system_ctx.size);

    let mut read_buffer = vec![0; size];
    let read_error = system_ctx.read(offset, &mut read_buffer);
    match (expect_success, read_error) {
        (true, Ok(())) => assert_eq!(vec![BYTEPATTERN; size], read_buffer),
        (false, Ok(())) => panic!("Unexpected ok from read that should fail with context size: {}, read offset: {}, read size: {}", system_ctx.size, offset, size),
        (false, Err(DError{error: DandelionError::InvalidRead, ..})) => (),
        (_, Err(err)) => panic!("Unexpected error while reading: {:?}", err),
    }
}

fn get_chunks(ctx: &mut Context, offset: usize, size: usize, expect_success: bool) {
    if expect_success {
        ctx.write(offset, &vec![BYTEPATTERN; size])
            .expect("Writing should succeed");
    }
    let mut total_read = 0usize;
    while total_read < size {
        let chunk_ref_result = ctx.get_chunk_ref(offset + total_read, size - total_read);
        match (expect_success, chunk_ref_result) {
            (true, Ok(chunk_ref)) => {
                assert_eq!(&vec![BYTEPATTERN; chunk_ref.len()], chunk_ref);
                assert_ne!(0, chunk_ref.len(), "Should not get zero size chunks");
                total_read += chunk_ref.len()
            }
            (false, Ok(_)) => panic!("Unexpected ok from get_chunk_ref"),
            (
                false,
                Err(DError {
                    error: DandelionError::InvalidRead,
                    ..
                }),
            ) => return,
            (_, Err(err)) => panic!("Unexpected error from get_chunk_ref {:?}", err),
        }
    }
}

#[cfg(any(feature = "cheri", feature = "kvm", feature = "mmu"))]
fn get_chunks_system_context(
    system_ctx: &mut Context,
    base_ctx: Context,
    offset: usize,
    size: usize,
    expect_success: bool,
) {
    let _ = transfer_memory(system_ctx, &Arc::from(base_ctx), 0, 0, system_ctx.size);

    let mut total_read = 0usize;
    while total_read < size {
        let chunk_ref_result = system_ctx.get_chunk_ref(offset + total_read, size - total_read);
        match (expect_success, chunk_ref_result) {
            (true, Ok(chunk_ref)) => {
                assert_eq!(&vec![BYTEPATTERN; chunk_ref.len()], chunk_ref);
                assert_ne!(0, chunk_ref.len(), "Should not get zero size chunks");
                total_read += chunk_ref.len()
            }
            (false, Ok(_)) => panic!("Unexpected ok from get_chunk_ref"),
            (
                false,
                Err(DError {
                    error: DandelionError::InvalidRead,
                    ..
                }),
            ) => return,
            (_, Err(err)) => panic!("Unexpected error from get_chunk_ref {:?}", err),
        }
    }
}

fn transfer(mut source: Context, mut destination: Context) {
    // If destination is a context, we assume that they are both
    // initialised to the same size. This is because context may be larger
    // than their requested size

    let mut size = source.size;

    match &destination.context {
        ContextType::System(_) => {
            // If destination is a systems context, we could have transfer from
            // different type of contexts, which may have different sizes for
            // the same initialisation parameter.
            // Thus, the assertion does not have to hold, even for correct initialisation
            size = destination.size;
        }
        _ => {
            assert!(size == destination.size);
        }
    }

    source
        .write(0, &vec![BYTEPATTERN; size])
        .expect("Writing should succeed");
    let source_ctxt_arc = Arc::new(source);
    transfer_memory(&mut destination, &source_ctxt_arc, 0, 0, size)
        .expect("Should successfully transfer");
    let mut read_buffer = vec![0; size];
    destination
        .read(0, &mut read_buffer)
        .expect("Context should return single value vector in range");
    for (index, actual) in read_buffer[0..size].iter().enumerate() {
        assert_eq!(
            BYTEPATTERN, *actual,
            "Read not equal for first time at {}, expected: {}, actual: {}",
            index, BYTEPATTERN, *actual
        );
    }
}

fn transfer_item(
    mut source: Context,
    mut destination: Context,
    offset: usize,
    item_size: usize,
    destination_index: usize,
    expect_result: DandelionResult<()>,
) -> Context {
    source
        .write(offset, &vec![BYTEPATTERN; item_size])
        .expect("Writing should succeed");

    // make sure the destination set exists
    destination.content.resize_with(destination_index + 1, || {
        Some(ContextDataSet {
            items: vec![],
            total_size: 0,
        })
    });
    let transfer_error = transfer_data_item(
        &mut destination,
        &Arc::new(source),
        destination_index,
        128,
        &ContextDataItem {
            ident: String::from(""),
            data: crate::Position {
                offset,
                size: item_size,
            },
            key: 0,
        },
    );
    assert_eq!(transfer_error, expect_result);
    if expect_result.is_err() {
        return destination;
    }
    // check transfer success
    assert!(destination_index < destination.content.len());
    let destination_set = destination.content[destination_index]
        .as_ref()
        .expect("Set should be present");
    assert_eq!(1, destination_set.items.len());
    assert_eq!("", destination_set.items[0].ident);
    assert_eq!(item_size, destination_set.items[0].data.size);
    let read_offset = destination_set.items[0].data.offset;
    let mut read_buffer = vec![0; item_size];
    destination
        .read(read_offset, &mut read_buffer)
        .expect("Context should be readable at item position");
    assert_eq!(vec![BYTEPATTERN; item_size], read_buffer);
    destination
}

fn write_after_transfer(mut source: Context, mut destination: Context, chunck_size: usize) {
    // If destination is a context, we assume that they are both
    // initialised to the same size. This is because context may be larger
    // than their requested size

    assert_eq!(source.size, destination.size);
    let mut size = source.size;
    assert!(source.size >= 9 * chunck_size);
    assert_ne!(chunck_size, 0);
    assert_eq!(chunck_size % 4, 0);

    match &destination.context {
        ContextType::System(_) => {
            // If destination is a systems context, we could have transfer from
            // different type of contexts, which may have different sizes for
            // the same initialisation parameter.
            // Thus, the assertion does not have to hold, even for correct initialisation
            size = destination.size;
        }
        _ => {
            assert!(size == destination.size);
        }
    }

    source
        .write(0, &vec![BYTEPATTERN; size])
        .expect("Writing should succeed");
    let source_ctxt_arc = Arc::new(source);

    // transfer two chuncks and write overlapping with the start of the the fist one
    transfer_memory(
        &mut destination,
        &source_ctxt_arc,
        chunck_size,
        chunck_size,
        2 * chunck_size,
    )
    .expect("Should successfully transfer");
    destination
        .write(chunck_size / 2, &vec![!BYTEPATTERN; chunck_size])
        .unwrap();
    let mut read_buffer = vec![0; 3 * chunck_size];
    destination
        .read(0, &mut read_buffer)
        .expect("Context should return single value vector in range");
    for (index, actual) in read_buffer[0..3 * chunck_size].iter().enumerate() {
        let expected = if index < chunck_size / 2 {
            0
        } else if index < chunck_size + chunck_size / 2 {
            !BYTEPATTERN
        } else {
            BYTEPATTERN
        };
        assert_eq!(
            expected, *actual,
            "Read not equal for first time at {}, expected: {}, actual: {}",
            index, expected, *actual
        );
    }

    let mut test_offset = 3 * chunck_size;
    // write into and over the end of the of the second chunck
    transfer_memory(
        &mut destination,
        &source_ctxt_arc,
        test_offset,
        test_offset,
        2 * chunck_size,
    )
    .expect("Should successfully transfer");
    let write_offset = test_offset + chunck_size + chunck_size / 2;
    destination
        .write(write_offset, &vec![!BYTEPATTERN; chunck_size])
        .unwrap();
    let mut read_buffer = vec![0; 3 * chunck_size];
    destination
        .read(test_offset, &mut read_buffer)
        .expect("Context should return single value vector in range");
    for (index, actual) in read_buffer[0..3 * chunck_size].iter().enumerate() {
        let expected = if index < chunck_size + chunck_size / 2 {
            BYTEPATTERN
        } else if index < 2 * chunck_size + chunck_size / 2 {
            !BYTEPATTERN
        } else {
            0
        };
        assert_eq!(
            expected, *actual,
            "Read not equal for first time at {}, expected: {}, actual: {}",
            index, expected, *actual
        );
    }
    test_offset += 3 * chunck_size;

    // transfer 3 chuncks, write into the middle of the middle one
    transfer_memory(
        &mut destination,
        &source_ctxt_arc,
        test_offset,
        test_offset,
        3 * chunck_size,
    )
    .expect("Should successfully transfer");
    let write_offset = test_offset + chunck_size + chunck_size / 4;
    destination
        .write(write_offset, &vec![!BYTEPATTERN; chunck_size / 2])
        .unwrap();
    let mut read_buffer = vec![0; 3 * chunck_size];
    destination
        .read(test_offset, &mut read_buffer)
        .expect("Context should return single value vector in range");
    for (index, actual) in read_buffer[0..3 * chunck_size].iter().enumerate() {
        let expected = if chunck_size + chunck_size / 4 - 1 < index
            && index < chunck_size + 3 * chunck_size / 4
        {
            !BYTEPATTERN
        } else {
            BYTEPATTERN
        };
        assert_eq!(
            expected, *actual,
            "Read not equal for first time at {}, expected: {}, actual: {}",
            index, expected, *actual
        );
    }
    test_offset += 3 * chunck_size;

    // transfer 1 chunk write right after the end of the chunk
    transfer_memory(
        &mut destination,
        &source_ctxt_arc,
        test_offset,
        size - chunck_size,
        chunck_size,
    )
    .expect("Should successfully transfer");
    let write_offset = test_offset + chunck_size + 1;
    destination
        .write(write_offset, &vec![!BYTEPATTERN; chunck_size / 2])
        .unwrap();
    let mut read_buffer = vec![0; 2 * chunck_size];
    destination
        .read(test_offset, &mut read_buffer)
        .expect("Context should return single value vector in range");
    for (index, actual) in read_buffer[0..2 * chunck_size].iter().enumerate() {
        let expected = if chunck_size < index && index < (chunck_size / 2) * 3 + 1 {
            !BYTEPATTERN
        } else if chunck_size <= index {
            0
        } else {
            BYTEPATTERN
        };
        assert_eq!(
            expected, *actual,
            "Read not equal for first time at {}, expected: {}, actual: {}",
            index, expected, *actual
        );
    }
}

// TODO make tests sweep ranges
macro_rules! domainTests {
    ($name : ident ; $domain : ty ; $init : expr; $chunk : expr) => {
        mod $name {
            use super::*;
            // domain tests
            #[test_log::test]
            fn test_aquire_success() {
                try_acquire::<$domain>($init, 1, true);
            }
            #[test_log::test]
            fn test_aquire_failure() {
                try_acquire::<$domain>($init, usize::MAX, false);
            }
            // context tests
            #[test_log::test]
            fn test_read_single_success() {
                let mut ctx = acquire::<$domain>($init, 1);
                read(&mut ctx, 0, 1, true);
            }
            #[test_log::test]
            fn test_read_large_success() {
                let mut ctx = acquire::<$domain>($init, 12288);
                read(&mut ctx, 2048, 8192, true);
            }
            #[test_log::test]
            fn test_read_single_oob_offset() {
                let mut ctx = acquire::<$domain>($init, 1);
                let offset = ctx.size;
                read(&mut ctx, offset, 1, false);
            }
            #[test_log::test]
            fn test_read_single_oob_size() {
                let mut ctx = acquire::<$domain>($init, 1);
                let size = ctx.size + 1;
                read(&mut ctx, 0, size, false);
            }
            #[test_log::test]
            fn test_chunk_ref_single_success() {
                let mut ctx = acquire::<$domain>($init, 1);
                get_chunks(&mut ctx, 0, 1, true);
            }
            #[test_log::test]
            fn test_chunk_ref_single_oob_offset() {
                let mut ctx = acquire::<$domain>($init, 1);
                let size = ctx.size + 1;
                get_chunks(&mut ctx, size, 1, false);
            }
            #[test_log::test]
            fn test_chunk_ref_single_oob_size() {
                let mut ctx = acquire::<$domain>($init, 1);
                let size = ctx.size + 1;
                get_chunks(&mut ctx, 0, size, false);
            }
            #[test_log::test]
            fn test_chunk_ref_large_success() {
                let mut ctx = acquire::<$domain>($init, 12288);
                get_chunks(&mut ctx, 2048, 8192, true);
            }
            #[test_log::test]
            fn test_write_single_oob_offset() {
                let mut ctx = acquire::<$domain>($init, 1);
                let offset = ctx.size;
                write(&mut ctx, offset, 1, false);
            }
            #[test_log::test]
            fn test_write_single_oob_size() {
                let mut ctx = acquire::<$domain>($init, 1);
                let size = ctx.size + 1;
                write(&mut ctx, 0, size, false);
            }
            #[test_log::test]
            fn test_transfer_single() {
                let domain = init_domain::<$domain>($init);
                let source = domain
                    .acquire_context(1)
                    .expect("Context should be allocatable");
                let destination = domain
                    .acquire_context(1)
                    .expect("Context should be allocatable");
                transfer(source, destination);
            }
            #[test_log::test]
            fn test_transfer_page() {
                let domain = init_domain::<$domain>($init);
                let source = domain
                    .acquire_context(4096)
                    .expect("Context should be allocatable");
                let destination = domain
                    .acquire_context(4096)
                    .expect("Context should be allocatable");
                transfer(source, destination);
            }
            #[test_log::test]
            fn test_transfer_dataitem_item() {
                let domain = init_domain::<$domain>($init);
                let source = domain
                    .acquire_context(4096)
                    .expect("Context should be allocatable");
                let destination = domain
                    .acquire_context(4096)
                    .expect("Context should be allocatable");
                transfer_item(source, destination, 0, 128, 2, Ok(()));
            }
            #[test_log::test]
            fn test_write_after_transfer() {
                let context_size = 11 * $chunk;
                let domain = init_domain::<$domain>($init);
                let source = domain
                    .acquire_context(context_size)
                    .expect("Context should be allocatable");
                let destination = domain
                    .acquire_context(context_size)
                    .expect("Context should be allocatable");
                write_after_transfer(source, destination, $chunk);
            }
        }
    };
}

#[cfg(any(feature = "cheri", feature = "kvm", feature = "mmu"))]
macro_rules! systemsDomainTests {
    ($name : ident ; $domain : ty ; $init : expr) => {
        mod $name {
            use super::*;

            #[test_log::test]
            fn testing_transfer_system_context() {
                let source = acquire::<$domain>($init, 4096);
                let destination = acquire::<SystemMemoryDomain>($init, 4096);
                transfer_item(source, destination, 0, 128, 2, Ok(()));
            }
            #[test_log::test]
            fn test_small_transfer_success() {
                let source = acquire::<$domain>($init, 1);
                let destination = acquire::<SystemMemoryDomain>($init, 1);
                transfer(source, destination)
            }
            #[test_log::test]
            fn test_page_transfer_success() {
                let size = 4096;
                let source = acquire::<$domain>($init, size);
                let destination = acquire::<SystemMemoryDomain>($init, size);
                transfer(source, destination)
            }
            #[test_log::test]
            fn test_large_transfer_success() {
                let size = 12288;
                let source = acquire::<$domain>($init, size);
                let destination = acquire::<SystemMemoryDomain>($init, size);
                transfer(source, destination)
            }
            #[test_log::test]
            fn test_larger_transfer_success() {
                let size = 65536;
                let source = acquire::<$domain>($init, size);
                let destination = acquire::<SystemMemoryDomain>($init, size);
                transfer(source, destination)
            }
            #[test_log::test]
            fn test_read_single_oob_offset() {
                let size = 1;
                let mut source = acquire::<$domain>($init, size);
                let mut destination = acquire::<SystemMemoryDomain>($init, size);
                source
                    .write(0, &vec![BYTEPATTERN; size])
                    .expect("Writing should succeed");
                read_system_context(&mut destination, source, size, 1, false);
            }
            #[test_log::test]
            fn test_read_single_oob_size() {
                let size = 1;
                let mut source = acquire::<$domain>($init, size);
                let mut destination = acquire::<SystemMemoryDomain>($init, size);
                source
                    .write(0, &vec![BYTEPATTERN; size])
                    .expect("Writing should succeed");
                read_system_context(&mut destination, source, 0, size + 1, false);
            }
            #[test_log::test]
            fn test_chunk_ref_single_success() {
                let size = 1;
                let mut source = acquire::<$domain>($init, size);
                let mut destination = acquire::<SystemMemoryDomain>($init, size);
                source
                    .write(0, &vec![BYTEPATTERN; size])
                    .expect("Writing should succeed");
                get_chunks_system_context(&mut destination, source, 0, 1, true);
            }
            #[test_log::test]
            fn test_chunk_ref_single_oob_offset() {
                let size = 1;
                let mut source = acquire::<$domain>($init, size);
                let mut destination = acquire::<SystemMemoryDomain>($init, size);
                source
                    .write(0, &vec![BYTEPATTERN; size])
                    .expect("Writing should succeed");
                get_chunks_system_context(&mut destination, source, size, 1, false);
            }
            #[test_log::test]
            fn test_chunk_ref_single_oob_size() {
                let size = 1;
                let mut source = acquire::<$domain>($init, size);
                let mut destination = acquire::<SystemMemoryDomain>($init, size);
                source
                    .write(0, &vec![BYTEPATTERN; size])
                    .expect("Writing should succeed");
                get_chunks_system_context(&mut destination, source, 0, size + 1, false);
            }
            #[test_log::test]
            fn test_chunk_ref_large_success() {
                let size = 12288;
                let mut source = acquire::<$domain>($init, size);
                let mut destination = acquire::<SystemMemoryDomain>($init, size);
                source
                    .write(0, &vec![BYTEPATTERN; size])
                    .expect("Writing should succeed");
                get_chunks_system_context(&mut destination, source, 2048, 8192, true);
            }
            #[test_log::test]
            fn test_fragmented_items_get_chunk_success() {
                // Here we test how the get_chunk function handles fractured memory
                let size = 1024;
                let mut source1 = acquire::<$domain>($init, size);
                let mut source2 = acquire::<$domain>($init, size);
                let mut system_ctx = acquire::<SystemMemoryDomain>($init, size);
                source1
                    .write(0, &vec![BYTEPATTERN; size])
                    .expect("Writing should succeed");
                source2
                    .write(0, &vec![BYTEPATTERN + 1; size])
                    .expect("Writing should succeed");

                let _ = transfer_memory(&mut system_ctx, &Arc::from(source1), 0, 0, 128);
                let _ = transfer_memory(&mut system_ctx, &Arc::from(source2), 128, 0, 128);

                let chunk_ref_result = system_ctx.get_chunk_ref(0, 256);
                match chunk_ref_result {
                    Ok(chunk_ref) => {
                        assert_eq!(&vec![BYTEPATTERN; 128], chunk_ref);
                    }
                    Err(DError {
                        error: DandelionError::InvalidRead,
                        ..
                    }) => panic!("Invalid read"),
                    Err(err) => panic!("Unexpected error from get_chunk_ref {:?}", err),
                }
            }
        }
    };
}

const DEFAULT_CHUNK_SIZE: usize = 4096;

use super::malloc::MallocMemoryDomain as mallocType;
domainTests!(malloc; mallocType; MemoryResource::None; DEFAULT_CHUNK_SIZE);

#[cfg(feature = "cheri")]
use super::cheri::CheriMemoryDomain as cheriType;
#[cfg(feature = "cheri")]
domainTests!(cheri; cheriType; MemoryResource::Anonymous { size: (2<<22) }; DEFAULT_CHUNK_SIZE);
#[cfg(feature = "cheri")]
systemsDomainTests!(cheri_system; cheriType; MemoryResource::Anonymous { size: (2<<22) });

#[cfg(feature = "kvm")]
use super::kvm::KvmMemoryDomain as kvmType;
#[cfg(feature = "kvm")]
use super::kvm::PAGE_SIZE as page_size;
#[cfg(feature = "kvm")]
domainTests!(kvm; kvmType; MemoryResource::Anonymous { size: (2<<22) }; page_size);
#[cfg(feature = "kvm")]
systemsDomainTests!(kvm_system; kvmType; MemoryResource::Anonymous { size: (2<<22) });

#[cfg(feature = "mmu")]
use super::mmu::MmuMemoryDomain as mmuType;
#[cfg(feature = "mmu")]
domainTests!(mmu; mmuType; MemoryResource::Shared { size: (2<<22) }; DEFAULT_CHUNK_SIZE);
#[cfg(feature = "mmu")]
systemsDomainTests!(mmu_system; mmuType; MemoryResource::Shared { size: (2<<22)});

/// Transfers a 5 page item at `offset`, returns the destination offset and the number of remapped pages.
#[cfg(feature = "kvm")]
fn kvm_transfer_item_at(offset: usize) -> (usize, usize) {
    let domain = init_domain::<kvmType>(MemoryResource::Anonymous { size: (2 << 22) });
    let source = domain.acquire_context(1 << 20).unwrap();
    let destination = domain.acquire_context(1 << 20).unwrap();
    let destination = transfer_item(source, destination, offset, 5 * page_size, 0, Ok(()));
    let ContextType::Kvm(kvm_context) = &destination.context else {
        panic!("Should get a kvm context");
    };
    let remapped_pages = kvm_context
        .overlay
        .values()
        .filter(|(page_type, _)| matches!(page_type, super::kvm::PageType::CoW))
        .count();
    let destination_offset = destination.content[0].as_ref().unwrap().items[0]
        .data
        .offset;
    (destination_offset, remapped_pages)
}

#[cfg(feature = "kvm")]
#[test]
fn item_aligned_to_16_is_remapped_not_copied() {
    let (offset, remapped_pages) = kvm_transfer_item_at(3 * page_size + 48);
    assert_eq!(48, offset % page_size);
    assert_eq!(4, remapped_pages);
}

#[cfg(feature = "kvm")]
#[test]
fn item_aligned_below_16_is_copied_to_aligned_offset() {
    let (offset, remapped_pages) = kvm_transfer_item_at(3 * page_size + 8);
    assert_eq!(0, offset % 128);
    assert_eq!(0, remapped_pages);
}
