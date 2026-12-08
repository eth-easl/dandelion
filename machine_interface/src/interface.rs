use crate::Position;
use dandelion_commons::{dandelion_err, err_dandelion, DandelionError, DandelionResult};
use libc::{c_int, size_t, uintptr_t};
use log::trace;
use memory::{
    context::{Context, ContextDataItem, ContextTrait},
    DataItem, DataSet, LocalData,
};
use std::sync::Arc;
extern crate alloc;

pub trait SizedIntTrait
where
    Self: Sized + Copy + Default,
{
    fn from_native(ptr: usize) -> DandelionResult<Self>;
    fn to_native(self) -> DandelionResult<usize>;
}

/// macro to convert usize to SizeT
macro_rules! size_t {
    ($val:expr) => {
        SizeT::from_native($val)?
    };
}
/// macro to convert SizeT to usize
macro_rules! usize {
    ($val:expr) => {
        SizeT::to_native($val)?
    };
}
/// macro to convert usize to PtrT
macro_rules! ptr_t {
    ($val:expr) => {
        PtrT::from_native($val)?
    };
}
/// macro to convert PtrT to usize
macro_rules! usize_ptr {
    ($val:expr) => {
        PtrT::to_native($val)?
    };
}

#[allow(dead_code)]
pub mod _32_bit {
    use super::*;

    impl SizedIntTrait for u32 {
        fn from_native(ptr: usize) -> DandelionResult<u32> {
            u32::try_from(ptr).map_err(|_| dandelion_err!(DandelionError::UsizeTypeConversionError))
        }
        fn to_native(self) -> DandelionResult<usize> {
            usize::try_from(self)
                .map_err(|_| dandelion_err!(DandelionError::UsizeTypeConversionError))
        }
    }

    pub type DandelionSystemData = super::DandelionSystemData<u32, u32>;
}

#[allow(dead_code)]
pub mod _64_bit {
    use super::*;

    impl SizedIntTrait for u64 {
        fn from_native(ptr: usize) -> DandelionResult<u64> {
            u64::try_from(ptr).map_err(|_| dandelion_err!(DandelionError::UsizeTypeConversionError))
        }
        fn to_native(self) -> DandelionResult<usize> {
            usize::try_from(self)
                .map_err(|_| dandelion_err!(DandelionError::UsizeTypeConversionError))
        }
    }

    pub type DandelionSystemData = super::DandelionSystemData<u64, u64>;
}

#[allow(dead_code)]
pub mod _native {
    use super::*;

    pub type DandelionSystemDataNative = DandelionSystemData<uintptr_t, size_t>;

    impl SizedIntTrait for uintptr_t {
        fn from_native(ptr: usize) -> DandelionResult<uintptr_t> {
            Ok(ptr as uintptr_t)
        }
        fn to_native(self) -> DandelionResult<usize> {
            Ok(self)
        }
    }
}

/// Version of the interface between the platform and functions, i.e. of the layout of the structs
/// in this file. Needs to be increased on every incompatible change and match the version the SDK
/// puts into the system data of a function.
pub const DANDELION_ABI_VERSION: u32 = 1;

#[derive(Debug, Clone, Default)]
#[repr(C)]
pub struct DandelionSystemData<PtrT: SizedIntTrait, SizeT: SizedIntTrait> {
    abi_version: u32, // uint32_t
    exit_code: c_int,
    heap_begin: PtrT,       // uintptr_t,
    heap_end: PtrT,         // uintptr_t,
    input_sets_len: SizeT,  // size_t,
    input_sets: PtrT,       // *const IoSetInfo,
    output_sets_len: SizeT, // size_t,
    output_sets: PtrT,      // *const IoSetInfo,
    input_bufs: PtrT,       // *const IoBufferDescriptor,
    output_bufs: PtrT,      // *const IoBufferDescriptor,
}

#[derive(Clone)]
#[repr(C)]
struct IoSetInfo<PtrT: SizedIntTrait, SizeT: SizedIntTrait> {
    ident: PtrT,      // uintptr_t,
    ident_len: SizeT, // size_t,
    offset: SizeT,    // size_t,
}

#[derive(Clone)]
#[repr(C)]
struct IoBufferDescriptor<PtrT: SizedIntTrait, SizeT: SizedIntTrait> {
    ident: PtrT,      // uintptr_t,
    ident_len: SizeT, // size_t,
    data: PtrT,       // uintptr_t,
    data_len: SizeT,  // size_t,
    key: SizeT,       // size_t,
    // Optional (defaults to 0) guest-defined logical size of the item. Summed up by the platform.
    logical_size: u64, // uint64_t
}

// The layout of the structs shared with functions has to match the one the SDK uses exactly, which we check at compile time.
const _: () = {
    use core::mem::{offset_of, size_of};
    type SystemData = DandelionSystemData<u64, u64>;
    type BufferDescriptor = IoBufferDescriptor<u64, u64>;
    assert!(offset_of!(SystemData, abi_version) == 0);
    assert!(offset_of!(SystemData, exit_code) == 4);
    assert!(offset_of!(SystemData, heap_begin) == 8);
    assert!(size_of::<SystemData>() == 72);
    assert!(offset_of!(BufferDescriptor, logical_size) == 40);
    assert!(size_of::<BufferDescriptor>() == 48);
};

/// Checks that the function was built against the interface version of this platform. The SDK
/// initializes the `abi_version` of the system data statically, so it can be read from the loaded
/// binary before the platform fills in the rest of the struct.
fn check_abi_version<PtrT: SizedIntTrait, SizeT: SizedIntTrait>(
    context: &Context,
    system_data_offset: usize,
) -> DandelionResult<()> {
    let mut found = 0u32;
    context.read(
        system_data_offset + core::mem::offset_of!(DandelionSystemData::<PtrT, SizeT>, abi_version),
        core::slice::from_mut(&mut found),
    )?;
    if found != DANDELION_ABI_VERSION {
        return err_dandelion!(DandelionError::UserError(
            dandelion_commons::UserError::AbiVersionMismatch {
                expected: DANDELION_ABI_VERSION,
                found,
            }
        ));
    }
    Ok(())
}

pub fn setup_input_structs<PtrT: SizedIntTrait, SizeT: SizedIntTrait>(
    context: &mut Context,
    system_data_offset: usize,
    input_set_names: &[(String, Option<DataSet>)],
    output_set_names: &[String],
) -> DandelionResult<()> {
    // check the abi version that the binary was built with. Abort on mismatch
    check_abi_version::<PtrT, SizeT>(context, system_data_offset)?;
    // prepare information to set up input sets, output sets and input buffers
    let input_buffer_number = context
        .content
        .iter()
        .map(|set_opt| set_opt.as_ref().map(|set| set.items.len()).unwrap_or(0))
        .sum();
    let input_set_number = context.content.len();
    let output_set_number = output_set_names.len();

    let mut input_buffers: Vec<IoBufferDescriptor<PtrT, SizeT>> = Vec::new();
    if input_buffers
        .try_reserve_exact(input_buffer_number)
        .is_err()
    {
        return err_dandelion!(DandelionError::OutOfMemory);
    }

    let mut input_sets: Vec<IoSetInfo<PtrT, SizeT>> = Vec::new();
    if input_sets
        .try_reserve_exact(context.content.len() + 1)
        .is_err()
    {
        return err_dandelion!(DandelionError::OutOfMemory);
    }
    // start writing input set info structs
    for (c, (name, _)) in input_set_names
        .iter()
        .enumerate()
        .take(context.content.len())
    {
        // get name and length
        let buffer_len = context.content[c]
            .as_ref()
            .map(|set| set.items.len())
            .unwrap_or(0);
        let string_offset = if !name.is_empty() {
            context.get_free_space_and_write_slice(name.as_bytes())? as usize
        } else {
            0
        };
        input_sets.push(IoSetInfo::<PtrT, SizeT> {
            ident: ptr_t!(string_offset),
            ident_len: size_t!(name.len()),
            offset: size_t!(input_buffers.len()),
        });
        // find buffers
        for b in 0..buffer_len {
            let (name, offset, size, key, logical_size) = context.content[c]
                .as_ref()
                .map(|set| {
                    let buffer = &set.items[b];
                    (
                        buffer.ident.clone(),
                        buffer.data.offset,
                        buffer.data.size,
                        buffer.key,
                        buffer.logical_size,
                    )
                })
                .unwrap_or((String::from(""), 0, 0, 0, 0));
            let name_length = name.len();
            let mut string_offset = 0;
            if name_length != 0 {
                string_offset = context.get_free_space_and_write_slice(name.as_bytes())? as usize;
            }
            input_buffers.push(IoBufferDescriptor::<PtrT, SizeT> {
                ident: ptr_t!(string_offset),
                ident_len: size_t!(name_length),
                data: ptr_t!(offset),
                data_len: size_t!(size),
                key: size_t!(key as usize),
                logical_size,
            });
        }
    }
    // write input sentinel set
    input_sets.push(IoSetInfo::<PtrT, SizeT> {
        ident: ptr_t!(0),
        ident_len: size_t!(0),
        offset: size_t!(input_buffers.len()),
    });

    let mut output_sets: Vec<IoSetInfo<PtrT, SizeT>> = Vec::new();
    if output_sets
        .try_reserve_exact(output_set_names.len() + 1)
        .is_err()
    {
        return err_dandelion!(DandelionError::OutOfMemory);
    }

    // start writing output set info structs
    for out_set_name in output_set_names.iter() {
        // insert the name into the context
        let mut string_offset = 0;
        let string_len = out_set_name.len();
        if string_len != 0 {
            string_offset =
                context.get_free_space_and_write_slice(out_set_name.as_bytes())? as usize;
        }
        output_sets.push(IoSetInfo::<PtrT, SizeT> {
            ident: ptr_t!(string_offset),
            ident_len: size_t!(string_len),
            offset: size_t!(0),
        });
    }
    output_sets.push(IoSetInfo::<PtrT, SizeT> {
        ident: ptr_t!(0),
        ident_len: size_t!(0),
        offset: size_t!(0),
    });

    let input_sets_offset: PtrT =
        ptr_t!(context.get_free_space_and_write_slice(&input_sets[..])? as usize);
    let output_sets_offset: PtrT =
        ptr_t!(context.get_free_space_and_write_slice(&output_sets[..])? as usize);
    let input_buffers_offset: PtrT =
        ptr_t!(context.get_free_space_and_write_slice(&input_buffers[..])? as usize);

    let heap_begin: PtrT = ptr_t!(context.get_last_item_end());
    let heap_end: PtrT = ptr_t!(context.size - 128);

    // fill in data for input sets
    // input set number and pointer (offset)
    // needs to happen after to get correct lower bound on stack
    let system_buffer = DandelionSystemData::<PtrT, SizeT> {
        abi_version: DANDELION_ABI_VERSION,
        exit_code: -1,
        heap_begin,
        heap_end,
        input_sets_len: size_t!(input_set_number),
        input_sets: input_sets_offset,
        output_sets_len: size_t!(output_set_number),
        output_sets: output_sets_offset,
        input_bufs: input_buffers_offset,
        output_bufs: PtrT::default(),
    };
    log::trace!(
        "System data: {},{}",
        system_data_offset,
        size_of::<DandelionSystemData<PtrT, SizeT>>(),
    );
    context.write(system_data_offset, core::slice::from_ref(&system_buffer))?;
    Ok(())
}

#[allow(unused)]
pub fn write_heap_end<PtrT: SizedIntTrait, SizeT: SizedIntTrait>(
    context: &mut Box<impl ContextTrait>,
    base_address: usize,
    heap_end: PtrT,
) -> DandelionResult<()> {
    let offset = base_address + core::mem::offset_of!(DandelionSystemData::<PtrT, SizeT>, heap_end);
    context.write(offset, &[heap_end])
}

/// Turns the output items read by read_output_structs into data items backed by the context
/// the function ran in.
pub fn output_data_items(
    context: Arc<Context>,
    output_sets: Vec<Vec<ContextDataItem>>,
) -> Vec<Arc<Vec<DataItem>>> {
    output_sets
        .into_iter()
        .map(|set| {
            Arc::new(
                set.into_iter()
                    .map(|item| {
                        DataItem::new_local(
                            item.ident,
                            item.key,
                            LocalData {
                                ctx: context.clone(),
                                pos: item.data,
                            },
                        )
                        .with_logical_size(item.logical_size)
                    })
                    .collect(),
            )
        })
        .collect()
}

// TODO: change to consume context and return Vec<Vec<DataItem>>
// Currently need to keep it this way, because KVM contexts to be changed after.
// Introduce subslicing interface on context types, then can apply this here to get DataItems only covering the specific range of each element.
pub fn read_output_structs<PtrT: SizedIntTrait, SizeT: SizedIntTrait>(
    context: &mut impl ContextTrait,
    base_address: usize,
) -> DandelionResult<(i32, Vec<Vec<ContextDataItem>>)> {
    // read the system buffer
    let mut system_struct = DandelionSystemData::<PtrT, SizeT>::default();
    context.read(base_address, core::slice::from_mut(&mut system_struct))?;

    // get exit value
    let exit_value = system_struct.exit_code;
    log::trace!("function exited with code: {}", exit_value);

    // get output set number +1 for sentinel set
    let output_set_number = usize!(system_struct.output_sets_len);
    log::trace!("output set number: {}", output_set_number);
    if output_set_number == 0 {
        return Ok((exit_value, Vec::new()));
    }
    let output_buffers_offset: usize = usize_ptr!(system_struct.output_bufs);
    // load output set info, + 1 to include sentinel set
    let mut output_set_info = vec![];
    if output_set_info.try_reserve(output_set_number + 1).is_err() {
        return err_dandelion!(DandelionError::OutOfMemory);
    }
    let empty_output_set = IoSetInfo::<PtrT, SizeT> {
        ident: ptr_t!(0),
        ident_len: size_t!(0),
        offset: size_t!(0),
    };
    output_set_info.resize_with(output_set_number + 1, || empty_output_set.clone());
    context.read(usize_ptr!(system_struct.output_sets), &mut output_set_info)?;

    let mut output_sets = vec![];
    if output_sets.try_reserve(output_set_number).is_err() {
        return err_dandelion!(DandelionError::OutOfMemory);
    }

    let output_buffer_number: usize = usize!(output_set_info[output_set_number].offset);

    let mut output_buffers = vec![];
    if output_buffers.try_reserve(output_buffer_number).is_err() {
        return err_dandelion!(DandelionError::OutOfMemory);
    }
    let empty_output_buffer = IoBufferDescriptor::<PtrT, SizeT> {
        ident: ptr_t!(0),
        ident_len: size_t!(0),
        data: ptr_t!(0),
        data_len: size_t!(0),
        key: size_t!(0),
        logical_size: 0,
    };
    output_buffers.resize_with(output_buffer_number, || empty_output_buffer.clone());
    context.read(output_buffers_offset, &mut output_buffers)?;
    assert_eq!(
        output_buffers
            .as_ptr()
            .align_offset(std::mem::align_of::<IoBufferDescriptor<PtrT, SizeT>>()),
        0
    );
    assert_eq!(output_buffers.len(), output_buffer_number);

    for output_set in 0..output_set_number {
        // find the number of items in the set
        let first_buffer = usize!(output_set_info[output_set].offset);
        let one_past_last_buffer = usize!(output_set_info[output_set + 1].offset);
        // if no items in set, push none to shortcut
        trace!(
            "Output set {}, first buffer: {}, one_past_last_buffer {}",
            output_set,
            first_buffer,
            one_past_last_buffer
        );
        if first_buffer >= one_past_last_buffer {
            output_sets.push(Vec::new());
            continue;
        }

        let ident_length = usize!(output_set_info[output_set].ident_len);
        let buffer_number = one_past_last_buffer - first_buffer;
        let mut buffers = Vec::with_capacity(buffer_number);
        if buffers.try_reserve(buffer_number).is_err() {
            return err_dandelion!(DandelionError::OutOfMemory);
        }

        for output_buffer in &output_buffers[first_buffer..one_past_last_buffer] {
            let buffer_ident_offset = usize_ptr!(output_buffer.ident);
            let buffer_ident_length = usize!(output_buffer.ident_len);
            let data_offset = usize_ptr!(output_buffer.data);
            let data_length = usize!(output_buffer.data_len);
            let key = usize!(output_buffer.key);
            let ident_string = if ident_length > 0 {
                let mut buffer_ident = vec![0u8; buffer_ident_length];
                context.read(buffer_ident_offset, &mut buffer_ident)?;
                String::from_utf8(buffer_ident).or(err_dandelion!(DandelionError::UserError(
                    dandelion_commons::UserError::InvalidIdentifier,
                )))?
            } else {
                "".to_string()
            };
            log::debug!(
                "Data item: identifier: {}, offset: {}, size: {}, key: {}, logical size: {}",
                ident_string,
                data_offset,
                data_length,
                key,
                output_buffer.logical_size
            );
            buffers.push(ContextDataItem {
                ident: ident_string,
                key: key as u32,
                data: Position {
                    offset: data_offset,
                    size: data_length,
                },
                logical_size: output_buffer.logical_size,
            });
        }
        // always need to push the set, to keep the numbering
        output_sets.push(buffers);
    }
    Ok((exit_value, output_sets))
}
