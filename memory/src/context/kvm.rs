use crate::{
    context::{Context, ContextTrait, ContextType, MemoryDomain},
    Position,
};

/// Guest page size. Defined here rather than in the kvm compute driver so that this crate does not
/// depend back on `machine_interface`; the driver's arch module uses the same value.
pub const PAGE_SHIFT: usize = 12;
pub const PAGE_SIZE: usize = 1 << PAGE_SHIFT;

// TODO: check if this needs to be an architecture dependent variable.
/// Size of a page table
const TABLE_SIZE: usize = PAGE_SIZE / size_of::<u64>();

const _: () = assert!(PAGE_SIZE.is_power_of_two());

pub fn round_down_to_page(address: usize) -> usize {
    address & !(PAGE_SIZE - 1)
}

pub const NUM_PAGE_QUEUES: usize = 64;
const _: () = assert!(NUM_PAGE_QUEUES.is_power_of_two());
const _: () = assert!(NUM_PAGE_QUEUES <= PAGE_SIZE / size_of::<u64>());

use super::MemoryResource;
use dandelion_commons::{dandelion_err, err_dandelion, DandelionError, DandelionResult};
use log::{debug, trace, warn};
use nix::sys::mman::{MapFlags, ProtFlags};
use std::{
    collections::{
        btree_map::Entry::{Occupied, Vacant},
        BTreeMap,
    },
    fmt::Debug,
    mem::ManuallyDrop,
    num::NonZeroUsize,
    ops::Deref,
    ptr::{self, NonNull},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
};

/// Most pages taken from a free list per lock acquisition.
const POP_BATCH: usize = 32;
/// Marks a free list as locked; shared with the guest page-fault handler.
const QUEUE_LOCKED: u64 = u64::MAX;

#[derive(Clone, Debug)]
pub enum PageType {
    CoW,
    Page,
}

struct PageInner {
    physical_addr: u64,
    backing_memory: NonNull<Memory>,
}

// The backing memory is only accessed through atomics or by the page's owner.
unsafe impl Send for PageInner {}
unsafe impl Sync for PageInner {}

impl PageInner {
    /// Takes the physical address without returning the page to the free lists.
    fn into_physical(self) -> u64 {
        ManuallyDrop::new(self).physical_addr
    }
}

impl Drop for PageInner {
    fn drop(&mut self) {
        unsafe { self.backing_memory.as_ref() }.return_pages(&[self.physical_addr]);
    }
}

impl Debug for PageInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Page")
            .field("physical", &self.physical_addr)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct Page {
    inner: Arc<PageInner>,
}

// TODO implement as_slice or something to directly get the mutable slice of the backing page
impl Page {
    /// # Safety
    /// `backing_memory` must outlive the page and all its clones.
    pub unsafe fn new(physical_addr: u64, backing_memory: &Memory) -> Self {
        Self {
            inner: Arc::new(PageInner {
                physical_addr,
                backing_memory: NonNull::from(backing_memory),
            }),
        }
    }

    pub fn get_slice(&mut self) -> &mut [u64] {
        let page_start = **self as usize;
        unsafe {
            core::slice::from_raw_parts_mut(
                self.inner
                    .backing_memory
                    .as_ref()
                    .slice
                    .as_ptr()
                    .add(page_start) as *mut u64,
                PAGE_SIZE / size_of::<u64>(),
            )
        }
    }
}

impl Deref for Page {
    type Target = u64;
    fn deref(&self) -> &Self::Target {
        &self.inner.physical_addr
    }
}

pub struct Memory {
    slice: &'static mut [u8],
}

impl Memory {
    // Need to allow mut from ref, since the memory is hidden behind an Arc for most time.
    // Ideally everything would be handled via pages, as they make ownership clear, but for that should
    // build a better page table representation.
    #[allow(clippy::mut_from_ref)]
    fn get_mut_u8(&self) -> &mut [u8] {
        unsafe { core::slice::from_raw_parts_mut(self.slice.as_ptr() as *mut _, self.slice.len()) }
    }

    // Need to allow mut from ref, since the memory is hidden behind an Arc for most time.
    #[allow(clippy::mut_from_ref)]
    pub fn get_mut_u64(&self) -> &mut [u64] {
        unsafe {
            core::slice::from_raw_parts_mut(
                self.slice.as_ptr() as *mut u64,
                self.slice.len() / size_of::<u64>(),
            )
        }
    }

    fn atomic_words(&self) -> &[AtomicU64] {
        unsafe {
            core::slice::from_raw_parts(
                self.slice.as_ptr() as *const AtomicU64,
                self.slice.len() / size_of::<u64>(),
            )
        }
    }

    /// Spins until the free list is locked and returns its root.
    fn lock_queue(&self, queue: usize) -> u64 {
        let root = &self.atomic_words()[queue];
        loop {
            let value = root.swap(QUEUE_LOCKED, Ordering::SeqCst);
            if value != QUEUE_LOCKED {
                return value;
            }
            std::hint::spin_loop();
        }
    }

    fn unlock_queue(&self, queue: usize, root: u64) {
        self.atomic_words()[queue].store(root, Ordering::Release);
    }

    /// Fills `pages` with physical addresses from the free lists, starting at the list for `address`.
    /// Either all requested pages are taken or none.
    fn pop_pages(&self, address: usize, pages: &mut [u64]) -> DandelionResult<()> {
        let words = self.atomic_words();
        let first_queue = address / PAGE_SIZE;
        let mut taken = 0;
        for queue in (first_queue..first_queue + NUM_PAGE_QUEUES).map(|q| q % NUM_PAGE_QUEUES) {
            while taken < pages.len() {
                let batch_end = usize::min(pages.len(), taken + POP_BATCH);
                let mut root = self.lock_queue(queue);
                while taken < batch_end && root != 0 {
                    pages[taken] = root;
                    root = words[root as usize / size_of::<u64>()].load(Ordering::Acquire);
                    taken += 1;
                }
                self.unlock_queue(queue, root);
                if root == 0 {
                    break;
                }
            }
            if taken == pages.len() {
                return Ok(());
            }
        }
        self.return_pages(&pages[..taken]);
        trace!("Dandelion error: Reached Capacity");
        err_dandelion!(DandelionError::DomainError(
            dandelion_commons::DomainError::ReachedCapacity
        ))
    }

    /// Takes a free page, preferring the free list for `address`.
    /// The caller must drop the page before the last reference to this memory.
    fn take_page(&self, address: usize) -> DandelionResult<Page> {
        let mut physical = [0];
        self.pop_pages(address, &mut physical)?;
        Ok(unsafe { Page::new(physical[0], self) })
    }

    /// Takes `count` free pages at once, or none if there are not enough.
    /// The caller must drop the pages before the last reference to this memory.
    fn take_pages(&self, address: usize, count: usize) -> DandelionResult<Vec<Page>> {
        let mut physical = vec![0; count];
        self.pop_pages(address, &mut physical)?;
        Ok(physical
            .into_iter()
            .map(|page| unsafe { Page::new(page, self) })
            .collect())
    }

    /// Returns pages to their free lists, with one lock acquisition per list.
    fn return_pages(&self, pages: &[u64]) {
        let words = self.atomic_words();
        let mut heads = [0u64; NUM_PAGE_QUEUES];
        let mut tails = [0u64; NUM_PAGE_QUEUES];
        for &physical in pages {
            let queue = (physical as usize / PAGE_SIZE) % NUM_PAGE_QUEUES;
            words[physical as usize / size_of::<u64>()].store(heads[queue], Ordering::Relaxed);
            if heads[queue] == 0 {
                tails[queue] = physical;
            }
            heads[queue] = physical;
        }
        for queue in 0..NUM_PAGE_QUEUES {
            if heads[queue] == 0 {
                continue;
            }
            let root = self.lock_queue(queue);
            words[tails[queue] as usize / size_of::<u64>()].store(root, Ordering::Relaxed);
            self.unlock_queue(queue, heads[queue]);
        }
    }
}

impl Debug for Memory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Memory")
            .field("base", &self.slice.as_ptr())
            .field("length", &self.slice.len())
            .finish()
    }
}

impl Drop for Memory {
    fn drop(&mut self) {
        unsafe {
            let base_pointer = core::ptr::NonNull::new_unchecked(self.slice.as_mut_ptr() as *mut _);
            nix::sys::mman::munmap(base_pointer, self.slice.len()).unwrap();
        }
    }
}

#[derive(Debug)]
pub struct KvmContext {
    /// Map of all the pages that are backing this context.
    /// Keys are the base addresses of the pages.
    pub overlay: BTreeMap<usize, (PageType, Page)>,
    // TODO: document lifetime dependencies somewhere, to make sure it is clear that unmapping the memory can cause issues.
    pub backing_memory: Arc<Memory>,
    pub context_size: usize,
}

unsafe impl Sync for KvmContext {}
unsafe impl Send for KvmContext {}

impl Drop for KvmContext {
    fn drop(&mut self) {
        let free_pages: Vec<u64> = std::mem::take(&mut self.overlay)
            .into_values()
            .filter_map(|(_, page)| Arc::into_inner(page.inner).map(PageInner::into_physical))
            .collect();
        self.backing_memory.return_pages(&free_pages);
    }
}

impl KvmContext {
    /// Takes a free page, preferring the free list for `address`.
    ///
    /// # Safety
    /// The page must be dropped before the last reference to this context's backing memory.
    pub unsafe fn get_page(&self, address: usize) -> DandelionResult<Page> {
        self.backing_memory.take_page(address)
    }

    /// Adds a page at the give offset
    pub fn add_page(&mut self, offset: usize) -> DandelionResult<(u64, &mut [u8])> {
        debug_assert_ne!(0, offset);
        match self.overlay.entry(offset) {
            Occupied(_) => err_dandelion!(DandelionError::InvalidWrite),
            Vacant(vacant) => {
                let page = self.backing_memory.take_page(offset)?;
                let page_start = *page as usize;
                vacant.insert_entry((PageType::Page, page));
                Ok((
                    page_start as u64,
                    &mut self.backing_memory.get_mut_u8()[page_start..page_start + PAGE_SIZE],
                ))
            }
        }
    }

    /// Backs `[0, size)` of a context without pages with fresh pages, taken in one batch.
    /// Nothing is zeroed except the buffer behind `size` in the last page.
    pub fn back_with_fresh_pages(&mut self, size: usize) -> DandelionResult<()> {
        if !self.overlay.is_empty() || size > self.context_size {
            return err_dandelion!(DandelionError::InvalidWrite);
        }

        // rotate the first free list, so concurrent callers do not contend on one lock
        static NEXT_QUEUE: AtomicUsize = AtomicUsize::new(0);
        let first_queue = NEXT_QUEUE.fetch_add(1, Ordering::Relaxed) % NUM_PAGE_QUEUES;
        let pages = self
            .backing_memory
            .take_pages(first_queue * PAGE_SIZE, size.div_ceil(PAGE_SIZE))?;
        if let Some(last) = pages.last() {
            let tail_start = **last as usize + (size - 1) % PAGE_SIZE + 1;
            self.backing_memory.get_mut_u8()[tail_start..**last as usize + PAGE_SIZE].fill(0);
        }
        self.overlay = pages
            .into_iter()
            .enumerate()
            .map(|(index, page)| (index * PAGE_SIZE, (PageType::Page, page)))
            .collect();
        Ok(())
    }

    /// Returns mutable slices covering `[0, size)` in order, merging physically adjacent pages.
    /// All pages in the range must be owned by this context alone, not copy on write or shared.
    pub fn page_slices_mut(&mut self, size: usize) -> DandelionResult<Vec<&mut [u8]>> {
        if size > self.context_size {
            return err_dandelion!(DandelionError::InvalidWrite);
        }

        let mut runs: Vec<(usize, usize)> = Vec::new();
        for offset in (0..size).step_by(PAGE_SIZE) {
            let page = match self.overlay.get(&offset) {
                Some((PageType::Page, page)) if Arc::strong_count(&page.inner) == 1 => {
                    **page as usize
                }
                _ => return err_dandelion!(DandelionError::InvalidWrite),
            };
            let length = usize::min(PAGE_SIZE, size - offset);
            match runs.last_mut() {
                Some((start, run_length)) if *start + *run_length == page => *run_length += length,
                _ => runs.push((page, length)),
            }
        }
        let base = self.backing_memory.get_mut_u8().as_mut_ptr();

        // SAFETY: the pages are disjoint and owned by this context, which stays borrowed mutably
        Ok(runs
            .into_iter()
            .map(|(start, length)| unsafe {
                core::slice::from_raw_parts_mut(base.add(start), length)
            })
            .collect())
    }

    pub fn get_subcontext(&self, position: &Position) -> Context {
        let overlay_start = round_down_to_page(position.offset);
        let overlay_end = (position.offset + position.size).next_multiple_of(PAGE_SIZE);
        let overlay: BTreeMap<_, _> = self
            .overlay
            .range(overlay_start..overlay_end)
            .map(|(key, value)| (*key, value.clone()))
            .collect();
        let context_size = overlay
            .last_key_value()
            .map(|(key, _)| *key + PAGE_SIZE)
            .unwrap_or(0);
        Context::new(
            ContextType::Kvm(Box::new(Self {
                context_size,
                overlay,
                backing_memory: self.backing_memory.clone(),
            })),
            context_size,
        )
    }
}

impl ContextTrait for KvmContext {
    fn write<T>(&mut self, offset: usize, data: &[T]) -> DandelionResult<()> {
        // check alignment
        if !offset.is_multiple_of(core::mem::align_of::<T>()) {
            debug!("Misaligned write at offset {}", offset);
            return err_dandelion!(DandelionError::WriteMisaligned);
        }

        // check if the write is within bounds
        let bytes_to_write = size_of_val(data);
        let write_end = offset + bytes_to_write;
        if write_end > self.context_size {
            debug!(
                "Write out of bounds at offset {} with size: {} for context size: {}",
                offset, bytes_to_write, self.context_size
            );
            return err_dandelion!(DandelionError::InvalidWrite);
        }
        trace!(
            "Write into kvm context at offset: {}, size: {}",
            offset,
            bytes_to_write
        );

        // convert data into u8 slice
        let mut write_memory =
            unsafe { core::slice::from_raw_parts(data.as_ptr() as *const u8, bytes_to_write) };

        // handle first page with possible partial write or write smaller than 1 page
        let write_offset = offset % PAGE_SIZE;
        if write_offset != 0 || bytes_to_write <= PAGE_SIZE {
            let page_write_size = if write_offset + bytes_to_write > PAGE_SIZE {
                PAGE_SIZE - write_offset
            } else {
                bytes_to_write
            };
            match self.overlay.entry(round_down_to_page(offset)) {
                Vacant(vacant) => {
                    let new_page = self.backing_memory.take_page(offset)?;
                    let page_start = *new_page as usize;
                    let page =
                        &mut self.backing_memory.get_mut_u8()[page_start..page_start + PAGE_SIZE];
                    page[0..write_offset].fill(0);
                    page[write_offset..write_offset + page_write_size]
                        .copy_from_slice(&write_memory[..page_write_size]);
                    page[write_offset + page_write_size..].fill(0);
                    vacant.insert((PageType::Page, new_page));
                }
                Occupied(mut occupied) => {
                    let (page_type, page) = occupied.get_mut();
                    match page_type {
                        PageType::CoW => {
                            let new_page = self.backing_memory.take_page(offset)?;
                            trace!(
                                "root after get_page: {}",
                                self.backing_memory.get_mut_u64()[0]
                            );
                            let new_page_start = *new_page as usize;
                            let old_page_start = **page as usize;
                            self.backing_memory.get_mut_u8().copy_within(
                                old_page_start..old_page_start + write_offset,
                                new_page_start,
                            );
                            self.backing_memory.get_mut_u8()[new_page_start + write_offset
                                ..new_page_start + write_offset + page_write_size]
                                .copy_from_slice(&write_memory[..page_write_size]);
                            self.backing_memory.get_mut_u8().copy_within(
                                old_page_start + write_offset + page_write_size
                                    ..old_page_start + PAGE_SIZE,
                                new_page_start + write_offset + page_write_size,
                            );
                            trace!(
                                "root after cow overwrite: {}",
                                self.backing_memory.get_mut_u64()[0]
                            );
                            occupied.insert((PageType::Page, new_page));
                        }
                        PageType::Page => {
                            let page_start = **page as usize;
                            let page = &mut self.backing_memory.get_mut_u8()
                                [page_start..page_start + PAGE_SIZE];
                            page[write_offset..write_offset + page_write_size]
                                .copy_from_slice(&write_memory[..page_write_size]);
                        }
                    };
                }
            }
            // advance the write memory
            write_memory = &write_memory[page_write_size..];
            // if we are done writing return
            if write_memory.is_empty() {
                return Ok(());
            }
        }

        // handle all pages with full copy
        let mut rounded_start = offset.next_multiple_of(PAGE_SIZE);
        let rounded_end = round_down_to_page(write_end);
        let owned_pages = self
            .overlay
            .range(rounded_start..rounded_end)
            .filter(|(_, (page_type, _))| matches!(page_type, PageType::Page))
            .count();
        let needed_pages = (rounded_end - rounded_start) / PAGE_SIZE - owned_pages;
        let mut new_pages = self
            .backing_memory
            .take_pages(rounded_start, needed_pages)?
            .into_iter();
        let mut to_insert = Vec::with_capacity(needed_pages);

        // TODO replace with cursor for easy removal / insert, as soon as it stabilizes
        for (&virtual_page_address, (page_type, page)) in
            self.overlay.range_mut(rounded_start..rounded_end)
        {
            // fill the gap before the next existing page
            while rounded_start < virtual_page_address {
                let new_page = new_pages.next().expect("Should have taken enough pages");
                let start = *new_page as usize;
                let page = &mut self.backing_memory.get_mut_u8()[start..start + PAGE_SIZE];
                page.copy_from_slice(&write_memory[..PAGE_SIZE]);
                write_memory = &write_memory[PAGE_SIZE..];
                to_insert.push((rounded_start, (PageType::Page, new_page)));
                rounded_start += PAGE_SIZE;
            }
            let page_start = match page_type {
                PageType::Page => **page as usize,
                PageType::CoW => {
                    let new_page = new_pages.next().expect("Should have taken enough pages");
                    let page_start = *new_page as usize;
                    to_insert.push((rounded_start, (PageType::Page, new_page)));
                    page_start
                }
            };
            let page = &mut self.backing_memory.get_mut_u8()[page_start..page_start + PAGE_SIZE];
            page.copy_from_slice(&write_memory[..PAGE_SIZE]);
            write_memory = &write_memory[PAGE_SIZE..];
            rounded_start += PAGE_SIZE;
        }

        // fill the pages after the last existing page
        for new_page in new_pages {
            let start = *new_page as usize;
            let page = &mut self.backing_memory.get_mut_u8()[start..start + PAGE_SIZE];
            page.copy_from_slice(&write_memory[..PAGE_SIZE]);
            write_memory = &write_memory[PAGE_SIZE..];
            to_insert.push((rounded_start, (PageType::Page, new_page)));
            rounded_start += PAGE_SIZE;
        }
        debug_assert_eq!(rounded_start, rounded_end);
        // Bulk add all new pages
        self.overlay.extend(to_insert);

        // handle last page with possible partial write
        if !write_memory.is_empty() {
            trace!(
                "writing left over at {} for {}",
                rounded_start,
                write_memory.len()
            );
            debug_assert!(write_memory.len() < PAGE_SIZE);
            match self.overlay.entry(rounded_start) {
                Vacant(vacant) => {
                    let new_page = self.backing_memory.take_page(rounded_start)?;
                    let page_start = *new_page as usize;
                    let page =
                        &mut self.backing_memory.get_mut_u8()[page_start..page_start + PAGE_SIZE];
                    page[0..write_memory.len()].copy_from_slice(write_memory);
                    page[write_memory.len()..].fill(0);
                    vacant.insert((PageType::Page, new_page));
                }
                Occupied(mut occupied) => {
                    let (page_type, page) = occupied.get_mut();
                    match page_type {
                        PageType::CoW => {
                            let old_page_start = **page as usize;
                            let new_page = self.backing_memory.take_page(rounded_start)?;
                            let new_page_start = *new_page as usize;
                            self.backing_memory.get_mut_u8()
                                [new_page_start..new_page_start + write_memory.len()]
                                .copy_from_slice(write_memory);
                            self.backing_memory.get_mut_u8().copy_within(
                                old_page_start + write_memory.len()..old_page_start + PAGE_SIZE,
                                new_page_start + write_memory.len(),
                            );
                            occupied.insert((PageType::Page, new_page));
                        }
                        PageType::Page => {
                            let page_start = **page as usize;
                            let page = &mut self.backing_memory.get_mut_u8()
                                [page_start..page_start + write_memory.len()];
                            page.copy_from_slice(write_memory);
                        }
                    };
                }
            }
        }
        Ok(())
    }

    fn read<T>(&self, mut offset: usize, read_buffer: &mut [T]) -> DandelionResult<()> {
        // check that buffer has proper allighment
        if !offset.is_multiple_of(core::mem::align_of::<T>()) {
            log::debug!("Misaligned write at offset {}", offset);
            return err_dandelion!(DandelionError::ReadMisaligned);
        }

        let read_size = core::mem::size_of_val(read_buffer);
        let mut read_memory = unsafe {
            core::slice::from_raw_parts_mut(read_buffer.as_mut_ptr() as *mut u8, read_size)
        };

        trace!(
            "Read from kvm context at offset: {}, size: {}",
            offset,
            read_size,
        );

        if read_size == 0 {
            return Ok(());
        }

        while !read_memory.is_empty() {
            let new_chunck = self.get_chunk_ref(offset, read_memory.len())?;
            let chunck_size = new_chunck.len();
            trace!("chunck size: {}", chunck_size);
            read_memory[..chunck_size].copy_from_slice(new_chunck);
            offset += chunck_size;
            read_memory = &mut read_memory[chunck_size..];
        }
        Ok(())
    }

    fn get_chunk_ref(&self, offset: usize, length: usize) -> DandelionResult<&[u8]> {
        if offset + length > self.context_size {
            return err_dandelion!(DandelionError::InvalidRead);
        }

        // check if the offset is into an overlayed object
        trace!(
            "Trying to get chunk at offset: {} with length {}",
            offset,
            length,
        );
        let page_start = round_down_to_page(offset);
        let (_, page_arc) = self
            .overlay
            .get(&page_start)
            .ok_or(dandelion_err!(DandelionError::InvalidRead))?;
        let page = **page_arc as usize;
        let page_offset = offset % PAGE_SIZE;
        let read_end = usize::min(page_offset + length, PAGE_SIZE);

        Ok(&self.backing_memory.slice[page + page_offset..page + read_end])
    }
}

// TODO: consider counting physical pages available (or approximation thereof) to delay scheduling when there are no pages
#[derive(Debug)]
pub struct KvmMemoryDomain {
    domain_memory: Arc<Memory>,
}
unsafe impl Send for KvmMemoryDomain {}
unsafe impl Sync for KvmMemoryDomain {}

impl KvmMemoryDomain {
    // TODO figure out how to make this only usable for tests
    // Checks if domain has all pages that would be expected if expected full,
    // otherwise, checks that no memory is available.
    pub fn check_memory(&self) {
        // the root page holding the list heads is never free
        let memory_size = (self.free_pages() + 1) * PAGE_SIZE;
        assert_eq!(self.domain_memory.slice.len(), memory_size);
    }

    /// Counts the pages in all free lists.
    pub fn free_pages(&self) -> usize {
        let memory = self.domain_memory.get_mut_u64();
        let mut free_pages = 0;
        for queue in 0..NUM_PAGE_QUEUES {
            let mut page_address = memory[queue];
            while page_address != 0 {
                free_pages += 1;
                page_address = memory[page_address as usize / size_of::<u64>()];
            }
        }
        free_pages
    }
}

impl MemoryDomain for KvmMemoryDomain {
    fn init(config: MemoryResource) -> DandelionResult<Box<dyn MemoryDomain>> {
        let size = match config {
            MemoryResource::Anonymous { size } => size,
            _ => {
                return err_dandelion!(DandelionError::DomainError(
                    dandelion_commons::DomainError::ConfigMissmatch,
                ))
            }
        };

        // make sure there is at least 1 pages in each page queue
        let domain_size = if size < (NUM_PAGE_QUEUES + 1) * PAGE_SIZE {
            warn!("Tried to create empty kvm domain, creating smallest possible size instead");
            // creating a single page domain, can be used for tests, but useless otherwise
            (NUM_PAGE_QUEUES + 1) * PAGE_SIZE
        } else {
            // Round up to 2 MB boundry
            size.next_multiple_of(PAGE_SIZE * TABLE_SIZE)
        };
        trace!("Creating KVM domain with size: {}", domain_size);

        let domain_start = unsafe {
            ptr::from_mut(
                nix::sys::mman::mmap_anonymous(
                    None,
                    NonZeroUsize::new(domain_size).expect("KVM domain should not have 0 size"),
                    ProtFlags::all(),
                    MapFlags::MAP_SHARED,
                )
                .or(err_dandelion!(DandelionError::DomainError(
                    dandelion_commons::DomainError::Mapping,
                )))?
                .as_mut(),
            ) as *mut u8
        };

        // to initialize the free page pointer list, need to cast it as u64 slice
        let memory = unsafe {
            core::slice::from_raw_parts_mut(
                domain_start as *mut u64,
                domain_size / size_of::<u64>(),
            )
        };
        let sendable_domain_start = domain_start as usize;

        // check how many threads to start
        let num_threads = std::thread::available_parallelism().unwrap().get();
        // function to initialize a subset of the page linked lists
        let init_func = move |thread_id: usize| {
            let memory = unsafe {
                core::slice::from_raw_parts_mut(
                    sendable_domain_start as *mut u64,
                    domain_size / size_of::<u64>(),
                )
            };
            // find out which part of the lists this thread checks
            for list_offset in (thread_id..NUM_PAGE_QUEUES).step_by(num_threads) {
                // the first address of the first page in the list
                let initial_skip = if list_offset == 0 {
                    NUM_PAGE_QUEUES
                } else {
                    list_offset
                };
                // step by number of u64 pointers that fit into single page
                // skip to first page of this list, then skip by number of page queues, to get to next one in the same queue
                for (page_index, page_start) in memory
                    .iter_mut()
                    .step_by(PAGE_SIZE / size_of::<u64>())
                    .enumerate()
                    .skip(initial_skip)
                    .step_by(NUM_PAGE_QUEUES)
                {
                    // compute base address of the page pointed to
                    let page_address = ((page_index + NUM_PAGE_QUEUES) * PAGE_SIZE) as u64;
                    *page_start = page_address
                }
                // set the first one in the root list
                memory[list_offset] = (initial_skip * PAGE_SIZE) as u64;
            }
        };

        log::info!("Starting to initialize state for KVM domain");

        let mut handles = Vec::with_capacity(num_threads);
        for thread_num in 0..num_threads {
            handles.push(std::thread::spawn(move || init_func(thread_num)));
        }
        for handle in handles {
            handle.join().unwrap();
        }

        // set last pages of each list to NULL pointer
        for address in memory
            .iter_mut()
            .step_by(PAGE_SIZE / size_of::<u64>())
            .skip(domain_size / PAGE_SIZE - NUM_PAGE_QUEUES)
        {
            *address = 0;
        }

        log::info!("Finished initializing state for KVM domain");

        Ok(Box::new(KvmMemoryDomain {
            domain_memory: Arc::new(Memory {
                slice: unsafe { core::slice::from_raw_parts_mut(domain_start, domain_size) },
            }),
        }))
    }

    fn acquire_context(&self, size: usize) -> DandelionResult<Context> {
        // round up to next page size
        if size > self.domain_memory.slice.len() {
            return err_dandelion!(DandelionError::DomainError(
                dandelion_commons::DomainError::InvalidMemorySize,
            ));
        }

        let new_context = Box::new(KvmContext {
            overlay: BTreeMap::new(),
            context_size: size,
            backing_memory: self.domain_memory.clone(),
        });
        Ok(Context::new(ContextType::Kvm(new_context), size))
    }
}

/// Function to find a destination offset, which allows to zero copy pages in the transfer
/// Return the index after which to insert the new occupation and the destination address
pub fn get_transfer_offset(
    occupation: &[crate::Position],
    source_offset: usize,
    context_size: usize,
    size: usize,
) -> DandelionResult<(usize, usize)> {
    // search for smallest space that is bigger than size
    // space start holds previous start
    // check how far the source is offset from the next page boundry and try to get a spot that has the same
    let page_offset = source_offset % PAGE_SIZE;
    let mut space_size = context_size + 1;
    let mut index = 0;
    let mut start_address = 0;
    for (window_index, occupied) in occupation.windows(2).enumerate() {
        let lower_end = occupied[0].offset + occupied[0].size;
        // find next address that has the same page alignment
        let on_next_page = usize::from(lower_end % PAGE_SIZE > page_offset) * PAGE_SIZE;
        let start = round_down_to_page(lower_end) + on_next_page + page_offset;
        let end = occupied[1].offset;
        let available = end.saturating_sub(start);
        if available >= size && available < space_size {
            space_size = available;
            index = window_index;
            start_address = start;
        }
    }
    trace!(
        "found a place to insert index {}, start address: {}, space_size {}, context size {}",
        index,
        start_address,
        space_size,
        context_size
    );
    if context_size + 1 == space_size {
        return err_dandelion!(DandelionError::ContextFull);
    }
    Ok((index, start_address))
}

pub fn transfer_into(
    destination: &mut KvmContext,
    source: &Arc<Context>,
    destination_offset: usize,
    source_offset: usize,
    size: usize,
) -> DandelionResult<()> {
    debug!(
        "Transfer into kvm context to offset: {}, size: {}",
        destination_offset, size
    );

    // check there is space and there is no overlap
    if source_offset + size > source.size {
        return err_dandelion!(DandelionError::InvalidRead);
    }
    if destination_offset + size > destination.context_size {
        debug!(
            "Trying to transfer into KVM context with destination {} + size {} > context size {}",
            destination_offset, size, destination.context_size
        );
        return err_dandelion!(DandelionError::InvalidWrite);
    }
    // don't need to check if transfers may partially overlap, since the occupation checks for that.
    // if occupation check was fine, can overwrite here (may happen because of planned overwrite or
    // because of page rounding)

    if let ContextType::Kvm(kvm_source_context) = &source.context {
        // check additional conditions for mapping to be possible
        if size >= PAGE_SIZE && source_offset % PAGE_SIZE == destination_offset % PAGE_SIZE {
            // insert the parts that can be remapped and copy the rest
            let rounded_start = destination_offset.next_multiple_of(PAGE_SIZE);
            let rounded_end = round_down_to_page(destination_offset + size);
            let rounded_size = rounded_end - rounded_start;
            let source_rounded_start = source_offset.next_multiple_of(PAGE_SIZE);
            let source_rounded_end = source_rounded_start + rounded_size;

            // copy front part
            let mut header_bytes = 0;
            let header_length = rounded_start - destination_offset;
            while header_bytes < header_length {
                let chunk = source
                    .get_chunk_ref(source_offset + header_bytes, header_length - header_bytes)?;
                debug_assert_ne!(0, chunk.len(), "Chunks should never be zero");
                destination.write(destination_offset + header_bytes, chunk)?;
                header_bytes += chunk.len();
            }

            // copy back part
            let mut trailer_bytes = 0;
            let trailer_length = (destination_offset + size) - rounded_end;
            while trailer_bytes < trailer_length {
                let chunk = source.get_chunk_ref(
                    source_rounded_end + trailer_bytes,
                    trailer_length - trailer_bytes,
                )?;
                debug_assert_ne!(0, chunk.len(), "Chunks should never be zero");
                destination.write(rounded_end + trailer_bytes, chunk)?;
                trailer_bytes += chunk.len();
            }

            // replace the destination range, so unbacked source pages read as zero
            let mut replaced = destination.overlay.split_off(&rounded_start);
            destination
                .overlay
                .append(&mut replaced.split_off(&rounded_end));
            drop(replaced);
            destination.overlay.extend(
                kvm_source_context
                    .overlay
                    .range(source_rounded_start..source_rounded_end)
                    .map(|(&source_address, (_, page))| {
                        (
                            source_address - source_rounded_start + rounded_start,
                            (PageType::CoW, page.clone()),
                        )
                    }),
            );
            trace!("overlay: {:?}", destination.overlay);
            return Ok(());
        }
    }
    trace!("Transfer into KVM context from other type of context");
    let mut bytes_written = 0;
    while bytes_written < size {
        let chunk = source.get_chunk_ref(source_offset + bytes_written, size - bytes_written)?;
        debug_assert_ne!(0, chunk.len(), "Chunks should never be zero");
        destination.write(destination_offset + bytes_written, chunk)?;
        bytes_written += chunk.len();
    }

    Ok(())
}

#[test]
fn check_can_get_pages() {
    let size = 5 * 1024 * 1024;
    let domain = Arc::new(KvmMemoryDomain::init(MemoryResource::Anonymous { size }).unwrap());
    unsafe {
        std::hint::assert_unchecked(
            std::mem::align_of_val(domain.as_ref()) == std::mem::align_of::<KvmMemoryDomain>(),
        )
    };
    let ptr = Arc::into_raw(domain.clone());
    let kvm_domain = unsafe { Arc::from_raw(ptr.cast::<Box<KvmMemoryDomain>>()) };
    println!("kvm domain: {:?}", kvm_domain);

    let context = domain.acquire_context(size).unwrap();
    let kvm_context = match context.context {
        ContextType::Kvm(kvm) => kvm,
        _ => panic!("Should not get other context"),
    };
    let expected_number_pages = size / PAGE_SIZE - 1;
    let mut pages = Vec::with_capacity(expected_number_pages);
    for _ in 0..expected_number_pages {
        pages.push(unsafe { kvm_context.get_page(0) }.unwrap())
    }
    drop(pages);

    kvm_domain.check_memory();

    // check if we take them again it still works
    let mut pages = Vec::with_capacity(expected_number_pages);
    for _ in 0..expected_number_pages {
        // use different offset to check it does not only work with the initial one
        pages.push(unsafe { kvm_context.get_page(3 * PAGE_SIZE) }.unwrap())
    }
    drop(pages);
}

#[cfg(test)]
mod kvm_tests {
    use super::*;

    fn kvm_domain(size: usize) -> Box<KvmMemoryDomain> {
        let domain = KvmMemoryDomain::init(MemoryResource::Anonymous { size }).unwrap();
        unsafe { Box::from_raw(Box::into_raw(domain) as *mut KvmMemoryDomain) }
    }

    fn kvm_context(domain: &KvmMemoryDomain, size: usize) -> Box<KvmContext> {
        match domain.acquire_context(size).unwrap().context {
            ContextType::Kvm(kvm) => kvm,
            _ => panic!("Should get a kvm context"),
        }
    }

    fn pattern(length: usize) -> Vec<u8> {
        (0..length).map(|i| (i % 251) as u8).collect()
    }

    // batch tests

    #[test]
    fn unaligned_multi_page_write_reads_back_and_frees_all_pages() {
        let domain = kvm_domain(4 << 20);
        let free_before = domain.free_pages();
        let mut context = kvm_context(&domain, 1 << 20);

        let data = pattern(37 * PAGE_SIZE + 123);
        context.write(PAGE_SIZE + 17, &data).unwrap();
        // overwrite part of it to reuse owned pages
        let overwrite = vec![0xAB_u8; 5 * PAGE_SIZE];
        context.write(3 * PAGE_SIZE + 5, &overwrite).unwrap();

        let mut expected = data.clone();
        expected[2 * PAGE_SIZE - 12..7 * PAGE_SIZE - 12].copy_from_slice(&overwrite);
        let mut read_back = vec![0u8; data.len()];
        context.read(PAGE_SIZE + 17, &mut read_back).unwrap();
        assert_eq!(expected, read_back);

        drop(context);
        assert_eq!(free_before, domain.free_pages());
        domain.check_memory();
    }

    #[test]
    fn failed_write_returns_taken_pages() {
        let domain = kvm_domain(2 << 20);
        let free_before = domain.free_pages();
        let mut context = kvm_context(&domain, 2 << 20);

        // the root page is never free, so this needs one page more than there is
        let data = pattern(2 << 20);
        assert!(context.write(0, &data).is_err());
        assert!(context.overlay.is_empty());

        drop(context);
        assert_eq!(free_before, domain.free_pages());
    }

    #[test]
    fn shared_pages_are_freed_by_last_context() {
        let domain = kvm_domain(4 << 20);
        let free_before = domain.free_pages();
        let mut context = kvm_context(&domain, 1 << 20);

        let data = pattern(16 * PAGE_SIZE);
        context.write(0, &data).unwrap();
        let shared = context.get_subcontext(&Position {
            offset: 0,
            size: data.len(),
        });

        drop(context);
        assert_eq!(free_before - 16, domain.free_pages());
        let mut read_back = vec![0u8; data.len()];
        shared.read(0, &mut read_back).unwrap();
        assert_eq!(data, read_back);

        drop(shared);
        assert_eq!(free_before, domain.free_pages());
    }

    #[test]
    fn fresh_pages_cover_range_as_slices_and_are_freed() {
        let domain = kvm_domain(2 << 20);
        // leave stale data in the free pages, to check that the tail is zeroed
        kvm_context(&domain, 8 * PAGE_SIZE)
            .write(0, &vec![0xFF_u8; 8 * PAGE_SIZE])
            .unwrap();
        let free_before = domain.free_pages();
        let size = 5 * PAGE_SIZE + 123;
        let data = pattern(size);

        let mut context = kvm_context(&domain, size);
        context.back_with_fresh_pages(size).unwrap();
        let mut written = 0;
        for slice in context.page_slices_mut(size).unwrap() {
            slice.copy_from_slice(&data[written..written + slice.len()]);
            written += slice.len();
        }
        assert_eq!(size, written);
        assert_eq!(free_before - 6, domain.free_pages());
        let mut read_back = vec![0u8; 6 * PAGE_SIZE];
        context.read(0, &mut read_back[..size]).unwrap();
        assert_eq!(data, read_back[..size]);
        let last_page = *context.overlay[&(5 * PAGE_SIZE)].1 as usize;
        assert!(
            context.backing_memory.get_mut_u8()[last_page + 123..last_page + PAGE_SIZE]
                .iter()
                .all(|byte| *byte == 0)
        );
        assert!(context.back_with_fresh_pages(size).is_err());

        drop(context);
        assert_eq!(free_before, domain.free_pages());
        let mut empty = kvm_context(&domain, 0);
        empty.back_with_fresh_pages(0).unwrap();
        assert!(empty.page_slices_mut(0).unwrap().is_empty());
    }

    #[test]
    fn page_slices_are_refused_for_unbacked_or_shared_pages() {
        let domain = kvm_domain(2 << 20);
        let mut context = kvm_context(&domain, 4 * PAGE_SIZE);
        context.write(0, &pattern(PAGE_SIZE)).unwrap();
        assert!(context.page_slices_mut(2 * PAGE_SIZE).is_err());
        assert_eq!(1, context.page_slices_mut(PAGE_SIZE).unwrap().len());

        let shared = context.get_subcontext(&Position {
            offset: 0,
            size: PAGE_SIZE,
        });
        assert!(context.page_slices_mut(PAGE_SIZE).is_err());
        let ContextType::Kvm(mut shared) = shared.context else {
            panic!("Should get a kvm context");
        };
        assert!(shared.page_slices_mut(PAGE_SIZE).is_err());
    }

    // transfer tests

    #[test]
    fn remap_keeps_page_positions_across_unbacked_source_pages() {
        let domain = kvm_domain(4 << 20);
        let mut source = kvm_context(&domain, 1 << 20);
        // pages 0, 2 and 3 are backed, page 1 is not
        for page in [0, 2, 3] {
            source
                .write(page * PAGE_SIZE, &vec![page as u8 + 1; PAGE_SIZE])
                .unwrap();
        }
        let source_size = source.context_size;
        let source = Arc::new(Context::new(ContextType::Kvm(source), source_size));

        let mut destination = kvm_context(&domain, 1 << 20);
        // stale data under the unbacked source page must not survive the transfer
        destination
            .write(9 * PAGE_SIZE, &vec![0xFF_u8; PAGE_SIZE])
            .unwrap();
        transfer_into(&mut destination, &source, 8 * PAGE_SIZE, 0, 4 * PAGE_SIZE).unwrap();

        assert!(!destination.overlay.contains_key(&(9 * PAGE_SIZE)));
        for page in [0, 2, 3] {
            let mut read_back = vec![0u8; PAGE_SIZE];
            destination
                .read((8 + page) * PAGE_SIZE, &mut read_back)
                .unwrap();
            assert_eq!(vec![page as u8 + 1; PAGE_SIZE], read_back);
            assert!(matches!(
                destination.overlay[&((8 + page) * PAGE_SIZE)].0,
                PageType::CoW
            ));
        }
    }
}
