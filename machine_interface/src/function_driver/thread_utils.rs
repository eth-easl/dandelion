use crate::{
    function_driver::{
        functions::FunctionConfig, ComputeResource, EngineWorkQueue, WorkDone, WorkToDo,
    },
    machine_config::EngineType,
};
use core::marker::Send;
use dandelion_commons::{
    err_dandelion,
    trace::{Recorder, Timestamp},
    DandelionError, DandelionResult, FunctionRegistryError,
};
use memory::{
    context::{self, Context},
    DataItem, DataSet,
};
use std::{sync::Arc, thread::spawn};

extern crate alloc;

pub trait EngineLoop: Sized {
    fn init(core_id: u8) -> DandelionResult<Self>;
    fn run(
        &mut self,
        config: FunctionConfig,
        context: Context,
        input_sets: &[(String, Option<DataSet>)],
        output_sets: &[String],
        recorder: &mut Recorder,
    ) -> DandelionResult<(i32, Vec<Arc<Vec<DataItem>>>)>;
    fn get_engine_type(&self) -> EngineType;
}

// Either use a local atomic bool as a waker or a channel if we want blocking
// functions for the waker
#[cfg(not(feature = "blocking_queue"))]
mod waker {
    use crate::{
        function_driver::{EngineWorkQueue, WorkToDo},
        promise::Debt,
    };
    use std::{
        future::Future,
        sync::atomic::{AtomicBool, Ordering},
        task::{Poll, RawWaker, RawWakerVTable, Waker},
    };

    fn waker_clone(data: *const ()) -> RawWaker {
        RawWaker::new(data, &WAKER_TABLE)
    }

    fn waker_wake(data: *const ()) {
        let atomic = unsafe { &*(data as *const AtomicBool) };
        atomic.store(true, Ordering::Release);
    }

    unsafe fn waker_wake_by_ref(data: *const ()) {
        waker_wake(data);
    }

    unsafe fn waker_drop(_: *const ()) {}

    const WAKER_TABLE: RawWakerVTable =
        RawWakerVTable::new(waker_clone, waker_wake, waker_wake_by_ref, waker_drop);

    pub(super) fn manual_pull(queue: &mut impl EngineWorkQueue) -> (WorkToDo, Debt) {
        let mut queue_future = core::pin::pin!(queue.get_compute_engine_args());

        let new_atomic = AtomicBool::new(false);
        let raw_waker = RawWaker::new(new_atomic.as_ptr() as *const (), &WAKER_TABLE);
        let waker = unsafe { Waker::from_raw(raw_waker) };
        let mut context = std::task::Context::from_waker(&waker);
        loop {
            if let Poll::Ready(work) = queue_future.as_mut().poll(&mut context) {
                return work;
            }
            // means it is still pending, wait for waker to be woken
            while new_atomic
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                core::hint::spin_loop();
            }
        }
    }
}

#[cfg(feature = "blocking_queue")]
mod waker {
    use crate::{
        function_driver::{EngineWorkQueue, WorkToDo},
        promise::Debt,
    };
    use std::{
        future::Future,
        sync::mpsc::{channel, Sender},
        task::{Poll, RawWaker, RawWakerVTable, Waker},
    };

    fn waker_clone(data: *const ()) -> RawWaker {
        let box_ref = unsafe { Box::from_raw(data as *mut Sender<()>) };
        let new_sender = box_ref.clone();
        // don't drop the original box
        let _ = Box::into_raw(box_ref);
        RawWaker::new(Box::into_raw(new_sender) as *const (), &WAKER_TABLE)
    }

    fn waker_wake(data: *const ()) {
        unsafe {
            waker_wake_by_ref(data);
            waker_drop(data);
        }
    }

    unsafe fn waker_wake_by_ref(data: *const ()) {
        let sender_ref = &*(data as *const Sender<()>);
        sender_ref.send(()).unwrap();
    }

    unsafe fn waker_drop(data: *const ()) {
        let _ = Box::from_raw(data as *mut Sender<()>);
    }

    const WAKER_TABLE: RawWakerVTable =
        RawWakerVTable::new(waker_clone, waker_wake, waker_wake_by_ref, waker_drop);

    pub(super) fn manual_pull(queue: &mut impl EngineWorkQueue) -> (WorkToDo, Debt) {
        let mut queue_future = core::pin::pin!(queue.get_compute_engine_args());
        let (sender, receiver) = channel::<()>();
        let sender_box = Box::new(sender);
        let raw_waker = RawWaker::new(Box::into_raw(sender_box) as *const (), &WAKER_TABLE);
        let waker = unsafe { Waker::from_raw(raw_waker) };
        let mut context = std::task::Context::from_waker(&waker);
        loop {
            if let Poll::Ready(work) = queue_future.as_mut().poll(&mut context) {
                return work;
            }
            // means it is still pending, wait for waker to be woken
            receiver.recv().unwrap();
        }
    }
}

fn run_thread<E: EngineLoop>(core_id: u8, mut queue: impl EngineWorkQueue, mut engine_state: E) {
    // set core affinity
    if !core_affinity::set_for_current(core_affinity::CoreId { id: core_id.into() }) {
        log::error!("core received core id that could not be set");
        return;
    }
    'engine: loop {
        // TODO catch unwind so we can always return an error or shut down gracefully
        let (args, debt) = waker::manual_pull(&mut queue);

        if !debt.is_alive() {
            continue 'engine;
        }

        match args {
            WorkToDo::FunctionArguments {
                function_id: _,
                function_alternatives,
                input_sets,
                metadata,
                caching,
                mut recorder,
            } => {
                let engine_type = engine_state.get_engine_type();
                let alternative = match function_alternatives
                    .into_iter()
                    .find(|alt| alt.engine == engine_type)
                {
                    Some(alt) => alt,
                    None => {
                        drop(recorder);
                        debt.fulfill(err_dandelion!(DandelionError::FunctionRegistry(
                            FunctionRegistryError::UnknownFunctionAlternative,
                        )));
                        continue;
                    }
                };
                let function = match alternative.load_function(caching, &mut recorder) {
                    Ok(func) => func,
                    Err(err) => {
                        drop(recorder);
                        debt.fulfill(Err(err));
                        continue;
                    }
                };

                recorder.set_timestamp_now(Timestamp::LoadStart);
                let mut function_context =
                    match function.load(&**alternative.domain, alternative.context_size) {
                        Ok(con) => con,
                        Err(err) => {
                            drop(recorder);
                            debt.fulfill(Err(err));
                            continue;
                        }
                    };

                recorder.set_timestamp_now(Timestamp::TransferStart);

                function_context.content.reserve(metadata.input_sets.len());

                for (set_index, (_, static_set)) in metadata.input_sets.iter().enumerate() {
                    // need to add each input set to the content
                    // the input_sets vec can have less entries than the functions defined sets (not all sets need to be used in composition)
                    let input_set = &input_sets[set_index];
                    let transfer_set = static_set.as_ref().unwrap_or(input_set);
                    // Always push the content set, even if it is empty / not present, so keep numbering consistent
                    if !transfer_set.is_empty() {
                        function_context.content.push(Some(crate::ContextDataSet {
                            items: Vec::with_capacity(transfer_set.len()),
                            total_size: 0,
                        }));
                        for source_item in transfer_set.items.iter() {
                            let local_item = match source_item.local_ref() {
                                Ok(data) => data,
                                Err(err) => {
                                    drop(recorder);
                                    debt.fulfill(Err(err));
                                    continue 'engine;
                                }
                            };
                            let local_source_item = crate::ContextDataItem {
                                ident: source_item.ident.clone(),
                                key: source_item.key,
                                data: local_item.pos,
                                logical_size: source_item.logical_size,
                            };
                            let transfer_result = context::transfer_data_item(
                                &mut function_context,
                                &local_item.ctx,
                                set_index,
                                128,
                                &local_source_item,
                            );

                            if let Err(transfer_error) = transfer_result {
                                drop(recorder);
                                debt.fulfill(Err(transfer_error));
                                continue 'engine;
                            }
                        }
                    } else {
                        function_context.content.push(None);
                    }
                }

                if !debt.is_alive() {
                    continue 'engine;
                }

                recorder.set_timestamp_now(Timestamp::EngineStart);

                let result = engine_state.run(
                    function.config.clone(),
                    function_context,
                    &metadata.input_sets,
                    &metadata.output_sets,
                    &mut recorder,
                );

                recorder.set_timestamp_now(Timestamp::EngineEnd);
                drop(recorder);
                drop(function);
                drop(alternative);
                drop(input_sets);

                // TODO return error from engine.
                if let Ok((exit_code, items)) = &result {
                    log::debug!("content: {}, state: {:?}", *exit_code, items);
                    if *exit_code != 0 {
                        debt.fulfill(err_dandelion!(DandelionError::UserError(
                            dandelion_commons::UserError::FunctionError(*exit_code),
                        )));
                        continue 'engine;
                    }
                }

                let results = result.map(|(_, items)| WorkDone::DataItems(items));
                debt.fulfill(results);
            }
            WorkToDo::SetsToResolve { .. } => {
                panic!("Compute engine should never get sets to resolve")
            }
            WorkToDo::RemoteToDelete { .. } => {
                panic!("Compute engine should never get remote data to delete")
            }
            WorkToDo::Shutdown(_) => {
                debt.fulfill(Ok(WorkDone::Resources(vec![ComputeResource::CPU(core_id)])));
                queue.remove_self_from_queue();
                return;
            }
        }
    }
}

pub fn start_thread<E: EngineLoop + Send + 'static>(
    cpu_slot: u8,
    queue: impl EngineWorkQueue + Send + 'static,
) -> DandelionResult<()> {
    let engine_state = E::init(cpu_slot)?;
    spawn(move || run_thread::<E>(cpu_slot, queue, engine_state));
    Ok(())
}
