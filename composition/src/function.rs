use std::{
    iter, mem,
    sync::{Arc, Mutex, MutexGuard},
};

use crate::{
    join_iterator::{JoinIterator, SetReduceIterator},
    reduction::Reduction,
    set::CompositionSet,
    sharding::{create_sharding_iter, AnyShardingMode, Sharding},
    Executor,
};
use dandelion_commons::FunctionId;
use log::trace;
use memory::data::{DataItem, DataSet, DataSetAccumulator};

enum InputSet {
    /// A completely empty blocking set.
    Incomplete,
    /// A set retaining blocking input from multiple sources that are not all complete yet.
    BlockingPending(DataSetAccumulator),
    /// A set retaining streaming input.
    StreamingPending(DataSetAccumulator),
    /// A complete set.
    Complete(DataSet),
}

impl InputSet {
    fn is_complete(&self) -> bool {
        matches!(self, InputSet::Complete(_))
    }

    fn get_set(&self) -> DataSet {
        match self {
            InputSet::Incomplete | InputSet::BlockingPending(_) => {
                panic!("get_set() called on incomplete set!")
            }
            InputSet::StreamingPending(acc) => acc.clone_set(),
            InputSet::Complete(set) => set.clone(),
        }
    }
}

struct Input {
    set: InputSet,
    sharding: Sharding,
    optional: bool,
    /// Whether this input has received any items.
    received_items: bool,
    /// The number of sources feeding into this input that have not yet completed.
    remaining_sources: usize,
}

struct Inner {
    /// Vector of optional inputs.
    inputs: Vec<Option<Input>>,
    outputs: Vec<Option<Arc<CompositionSet>>>,
    needs_retention: bool,
    incomplete_blocking: usize,
    incomplete_total: usize,
    num_outstanding: usize,
    all_started: bool,
    reduction: Option<Reduction>,
}

impl Inner {
    fn is_blocking(&self) -> bool {
        self.incomplete_blocking > 0
    }
    fn is_complete(&self) -> bool {
        self.incomplete_total == 0
    }
}

pub(crate) struct Function {
    composition_idx: usize,
    inner: Mutex<Inner>,
    // TODO: Replace the min_set_bytes and function_id fields with a reference to the FunctionType
    //       resolved from the registry once when the Composition is built. This requires moving
    //       some of the definitions into the commons crate (Metadata, FunctionType, FunctionAlternatives, ...)
    min_set_bytes: Vec<usize>,
    function_id: FunctionId,
    join_order: Arc<Vec<usize>>,
}

impl Function {
    pub(crate) fn new(
        idx: usize,
        function_id: FunctionId,
        inputs: &[Option<(Sharding, bool, usize)>],
        join_order: Arc<Vec<usize>>,
        outputs: Vec<Option<Arc<CompositionSet>>>,
        mut min_set_bytes: Vec<usize>,
        reduction: Option<Reduction>,
    ) -> Function {
        min_set_bytes.resize(inputs.len(), 0);
        // TODO: Retention is only needed when more than one input is still streaming. So this could
        //       be improved further.
        let needs_retention = inputs.len() > 1;
        let mut incomplete_blocking = 0;
        let mut incomplete_total = 0;
        let inputs = inputs
            .iter()
            .map(|in_opt| {
                in_opt.as_ref().map(|(sharding, optional, num_sources)| {
                    let set = if !sharding.is_blocking() {
                        InputSet::StreamingPending(DataSetAccumulator::new())
                    } else {
                        incomplete_blocking += 1;
                        InputSet::Incomplete
                    };
                    incomplete_total += 1;
                    Input {
                        set,
                        sharding: *sharding,
                        optional: *optional,
                        received_items: false,
                        remaining_sources: *num_sources,
                    }
                })
            })
            .collect();

        Function {
            composition_idx: idx,
            inner: Mutex::new(Inner {
                inputs,
                outputs,
                incomplete_blocking,
                incomplete_total,
                needs_retention,
                num_outstanding: 0,
                all_started: false,
                reduction,
            }),
            min_set_bytes,
            function_id,
            join_order,
        }
    }

    /// Assumes this is only called once for each set feeding a blocking input.
    pub(crate) fn in_set_complete(
        &self,
        data_set: DataSet,
        set_idx: usize,
        any_sharding_mode: &AnyShardingMode,
        exec: &mut impl Executor,
    ) {
        let mut inner = self.inner.lock().expect("Function lock poisoned!");

        debug_assert!(
            inner.is_blocking(),
            "in_set_complete was called on non-blocking function!"
        );
        debug_assert!(
            inner.inputs[set_idx]
                .as_ref()
                .map_or_else(|| true, |x| x.sharding.is_blocking()),
            "in_set_complete was called on non-blocking input set"
        );

        if let Some(input) = inner.inputs[set_idx].as_mut() {
            debug_assert!(
                input.remaining_sources > 0,
                "in_set_complete was called on an already complete input set"
            );

            input.remaining_sources -= 1;
            let input_complete = input.remaining_sources == 0;
            let sharding = input.sharding;
            input.set = match (
                mem::replace(&mut input.set, InputSet::Incomplete),
                input_complete,
            ) {
                (InputSet::Incomplete, true) => InputSet::Complete(data_set),
                (InputSet::Incomplete, false) => {
                    let mut acc = DataSetAccumulator::new();
                    acc.push_set(data_set);
                    InputSet::BlockingPending(acc)
                }
                (InputSet::BlockingPending(mut acc), false) => {
                    acc.push_set(data_set);
                    InputSet::BlockingPending(acc)
                }
                (InputSet::BlockingPending(mut acc), true) => {
                    acc.push_set(data_set);
                    InputSet::Complete(if sharding.requires_sorting() {
                        acc.collect()
                    } else {
                        acc.collect_unsorted()
                    })
                }
                _ => panic!("Blocking input set is already complete."),
            };
            if !input_complete {
                // still waiting for other sets feeding this input
                return;
            }
            if sharding.is_blocking() {
                inner.incomplete_blocking -= 1;
            }
            inner.incomplete_total -= 1;
        }

        self.start_invocations(inner, any_sharding_mode, exec);
    }

    /// Creates the invocations for the current inputs if all blocking inputs are complete.
    fn start_invocations(
        &self,
        mut inner: MutexGuard<Inner>,
        any_sharding_mode: &AnyShardingMode,
        exec: &mut impl Executor,
    ) {
        let mut num_created = 0;
        if !inner.is_blocking() {
            let mut sets = Vec::with_capacity(inner.inputs.len());
            let mut runnable = true;
            for in_opt in inner.inputs.iter() {
                if let Some(Input {
                    set,
                    sharding,
                    optional,
                    ..
                }) = in_opt
                {
                    let data_set = set.get_set();
                    if data_set.is_empty() {
                        if *optional && set.is_complete() {
                            sets.push(None);
                            continue;
                        } else {
                            runnable = false;
                            break;
                        }
                    }
                    sets.push(Some((data_set, *sharding)));
                } else {
                    sets.push(None);
                }
            }
            if runnable {
                let num_sets = sets.len();
                let partial_reduction = inner.reduction.as_mut().and_then(|reduction| {
                    reduction.next_partial_reduction(&mut sets, &self.min_set_bytes)
                });
                let mut iter = create_sharding_iter(
                    sets,
                    &self.join_order,
                    any_sharding_mode,
                    &self.min_set_bytes,
                );
                if let Some((reduce_sets, partitions, write_idcs)) = partial_reduction {
                    // the reduce inputs are pending until all partial invocations have finished
                    for input_idx in write_idcs.iter() {
                        if let Some(input) = inner.inputs[*input_idx].as_mut() {
                            input.set = InputSet::Incomplete;
                            inner.incomplete_blocking += 1;
                            inner.incomplete_total += 1;
                        }
                    }
                    iter = SetReduceIterator::new(iter, reduce_sets, partitions, write_idcs);
                }
                num_created = self.enqueue_invocations(iter, num_sets, exec);
            }
        }

        // partial invocations feed the function again, in which case it is not complete anymore
        let complete = inner.is_complete();
        inner.num_outstanding += num_created;
        inner.all_started = complete;
        // each invocation holds its own inputs, so the data can be freed as invocations finish
        let released_inputs = if complete {
            mem::take(&mut inner.inputs)
        } else {
            Vec::new()
        };

        if complete && num_created == 0 {
            // If this function ever created invocations it became non-blocking after which the
            // push_streaming_item function is called instead of this one. Therefore, we can
            // assume that if no invocations were created there are also no outstanding invocations.
            let empty_items = Arc::new(vec![]);
            for out_set in inner.outputs.iter().flatten() {
                out_set.push_items(empty_items.clone(), complete, any_sharding_mode, exec);
            }
            inner.outputs.clear()
        }
        drop(inner);
        drop(released_inputs); // this may take some time (freeing memory) so release lock first
    }

    /// Assumes this is only called once with `complete = true` for each set feeding the input.
    pub(crate) fn push_streaming_items(
        &self,
        set_idx: usize,
        mut items: Arc<Vec<DataItem>>,
        complete: bool,
        any_sharding_mode: &AnyShardingMode,
        exec: &mut impl Executor,
    ) {
        let mut inner = self.inner.lock().expect("Function lock poisoned!");
        debug_assert!(
            inner.inputs[set_idx]
                .as_ref()
                .map_or_else(|| true, |x| !x.sharding.is_blocking()),
            "push_streaming_items was called on blocking input set"
        );

        let needs_retention = inner.needs_retention;
        let Some(input) = inner.inputs[set_idx].as_mut() else {
            panic!("Streamed input set is None.");
        };
        debug_assert!(
            input.remaining_sources > 0,
            "push_streaming_items was called on an already complete input set"
        );

        // the input is only complete once all sets feeding it are complete
        let input_complete = complete && {
            input.remaining_sources -= 1;
            input.remaining_sources == 0
        };
        input.received_items |= !items.is_empty();
        if needs_retention {
            match &mut input.set {
                InputSet::StreamingPending(acc) => acc.push_items(&items),
                _ => panic!("Streamed input set is not a pending local set."),
            }
        }

        let mut runnable = !inner.is_blocking();
        let mut sets = Vec::with_capacity(inner.inputs.len());
        if runnable {
            for (idx, in_opt) in inner.inputs.iter().enumerate() {
                if let Some(Input {
                    set,
                    sharding,
                    optional,
                    received_items,
                    ..
                }) = in_opt
                {
                    let (data_set, set_complete) = if idx == set_idx {
                        // this is the case once so we can pass ownership with a mem::take
                        (DataSet::from_items(mem::take(&mut items)), input_complete)
                    } else {
                        (set.get_set(), set.is_complete())
                    };
                    if data_set.is_empty() {
                        if *optional && set_complete && !*received_items {
                            sets.push(None);
                            continue;
                        } else {
                            runnable = false;
                            break;
                        }
                    }
                    sets.push(Some((data_set, *sharding)));
                } else {
                    sets.push(None);
                }
            }
        }
        drop(inner);

        let num_created = if runnable {
            let num_sets = sets.len();
            let iter = create_sharding_iter(
                sets,
                &self.join_order,
                any_sharding_mode,
                &self.min_set_bytes,
            );
            self.enqueue_invocations(iter, num_sets, exec)
        } else {
            0
        };

        let mut inner = self.inner.lock().expect("Function lock poisoned!");
        inner.num_outstanding += num_created;
        if input_complete {
            inner.incomplete_total -= 1;
            if inner.needs_retention {
                if let Some(input) = inner.inputs[set_idx].as_mut() {
                    match mem::replace(&mut input.set, InputSet::Incomplete) {
                        InputSet::StreamingPending(acc) => {
                            input.set = InputSet::Complete(acc.collect_unsorted())
                        }
                        other => input.set = other,
                    }
                }
            }

            inner.all_started = inner.inputs.iter().enumerate().all(|(idx, in_opt)| {
                in_opt
                    .as_ref()
                    .is_none_or(|input| idx == set_idx || input.set.is_complete())
            });

            let released_inputs = if inner.all_started {
                mem::take(&mut inner.inputs)
            } else {
                Vec::new()
            };
            if inner.all_started && inner.num_outstanding == 0 {
                let empty_items = Arc::new(vec![]);
                for out_set in inner.outputs.iter().flatten() {
                    out_set.push_items(
                        empty_items.clone(),
                        input_complete,
                        any_sharding_mode,
                        exec,
                    );
                }
                inner.outputs.clear()
            }
            drop(inner);
            drop(released_inputs); // this may take some time (freeing memory) so release lock first
        }
    }

    /// Enqueues an invocation for each element of the iterator and returns how many were created.
    fn enqueue_invocations(
        &self,
        iter_opt: Option<Box<dyn JoinIterator>>,
        num_sets: usize,
        exec: &mut impl Executor,
    ) -> usize {
        let Some(mut iter) = iter_opt else {
            return 0;
        };

        let mut num_created = 0;
        exec.enqueue_invocations(
            self.function_id.clone(),
            self.composition_idx,
            iter::from_fn(|| {
                // The sharding iterator starts out on its first element, so only advance after that.
                // Once `advance` returned false we're done.
                if num_created > 0 && !iter.advance() {
                    return None;
                }
                let mut input = vec![DataSet::default(); num_sets];
                iter.fill_in(&mut input);
                trace!(
                    "Computed sharding invocation: {}, {}, {:?}",
                    self.function_id,
                    self.composition_idx,
                    input
                );
                num_created += 1;
                Some(input)
            }),
        );
        num_created
    }

    pub(crate) fn add_invocation_output(
        &self,
        sets: Vec<Arc<Vec<DataItem>>>,
        any_sharding_mode: &AnyShardingMode,
        exec: &mut impl Executor,
    ) {
        let mut guard = self.inner.lock().expect("Function lock poisoned!");
        let inner = &mut *guard;

        inner.num_outstanding -= 1;

        // feed outputs of a partial reduction back into the reduction
        if let Some(reduction) = inner.reduction.as_mut().filter(|_| !inner.all_started) {
            reduction.add_partial_output(&sets);
            if inner.num_outstanding > 0 {
                return;
            }

            for reduction_set in reduction.reduction_sets.iter_mut() {
                if let Some(input) = inner.inputs[reduction_set.input_idx].as_mut() {
                    let collected =
                        mem::replace(&mut reduction_set.partial_set, DataSetAccumulator::new());
                    input.set = InputSet::Complete(if input.sharding.requires_sorting() {
                        collected.collect()
                    } else {
                        collected.collect_unsorted()
                    });
                    inner.incomplete_blocking -= 1;
                    inner.incomplete_total -= 1;
                }
            }
            self.start_invocations(guard, any_sharding_mode, exec);
            return;
        }

        let complete = inner.all_started && inner.num_outstanding == 0;

        if sets.is_empty() {
            let empty_items = Arc::new(vec![]);
            for out_set in inner.outputs.iter().flatten() {
                out_set.push_items(empty_items.clone(), complete, any_sharding_mode, exec);
            }
        } else {
            debug_assert_eq!(sets.len(), inner.outputs.len());
            for (data, out_set_opt) in sets.into_iter().zip(inner.outputs.iter()) {
                if let Some(out_set) = out_set_opt {
                    out_set.push_items(data, complete, any_sharding_mode, exec);
                }
            }
        }

        if complete {
            inner.outputs.clear()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Executor;

    /// An invocation as enqueued by the composition, collected by the tests to inspect it.
    /// The [`Executor`] implementation also serves the unit tests of the other modules.
    #[derive(Debug)]
    #[allow(dead_code)] // not every field is checked by the current tests
    pub(crate) struct Invocation {
        pub function_id: FunctionId,
        pub composition_idx: usize,
        pub input: Vec<DataSet>,
    }

    impl Executor for Vec<Invocation> {
        fn enqueue_invocations<T: IntoIterator<Item = Vec<DataSet>>>(
            &mut self,
            function_id: FunctionId,
            composition_idx: usize,
            inv_input_iter: T,
        ) {
            self.extend(inv_input_iter.into_iter().map(|input| Invocation {
                function_id: function_id.clone(),
                composition_idx,
                input,
            }));
        }
    }
    use memory::{data::Position, Context, LocalData};

    /// A small real context for tests; the composition layer only tracks items, it never reads
    /// their bytes, so any context of sufficient size will do.
    fn test_context() -> Arc<Context> {
        use memory::context::read_only::ReadOnlyContext;
        Arc::new(ReadOnlyContext::from_boxed(vec![0u8; 4096].into_boxed_slice()).expect("context"))
    }

    impl Function {
        /// Whether all invocations were started and have finished.
        pub(crate) fn is_complete(&self) -> bool {
            let inner = self.inner.lock().expect("Function lock poisoned!");
            inner.all_started && inner.num_outstanding == 0
        }
    }

    fn fid(name: &str) -> FunctionId {
        Arc::new(name.to_string())
    }

    fn item(key: u32) -> DataItem {
        DataItem::new_local(
            format!("item-{key}"),
            key,
            LocalData {
                ctx: test_context(),
                pos: Position { offset: 0, size: 0 },
            },
        )
    }

    fn items(keys: &[u32]) -> Arc<Vec<DataItem>> {
        Arc::new(keys.iter().copied().map(item).collect())
    }

    fn push(set: &CompositionSet, keys: &[u32], complete: bool) -> Vec<Invocation> {
        let mut invocations = Vec::new();
        set.push_items(
            items(keys),
            complete,
            &AnyShardingMode::MaxSharding,
            &mut invocations,
        );
        invocations
    }

    #[test]
    fn blocking_input_defers_invocation_until_complete() {
        let input_set = Arc::new(CompositionSet::new());
        let function = Arc::new(Function::new(
            0,
            fid("F"),
            &[Some((Sharding::All, false, 1))],
            vec![0].into(),
            vec![None],
            vec![0],
            None,
        ));
        input_set.add_blocking_consumer(function.clone(), 0, false);

        // The input hasn't arrived yet.
        assert!(!function.is_complete());

        let invocations = push(&input_set, &[1, 2], true);
        assert_eq!(
            invocations.len(),
            1,
            "an `all`-sharded input runs exactly once"
        );
        assert_eq!(invocations[0].input[0].items.len(), 2);
    }

    #[test]
    fn all_input_combines_with_each_input_producing_one_invocation_per_each_item() {
        let all_set = Arc::new(CompositionSet::new());
        let each_set = Arc::new(CompositionSet::new());
        let function = Arc::new(Function::new(
            0,
            fid("F"),
            &[
                Some((Sharding::All, false, 1)),
                Some((Sharding::Each, false, 1)),
            ],
            vec![0, 1].into(),
            vec![None],
            vec![0, 0],
            None,
        ));
        all_set.add_blocking_consumer(function.clone(), 0, false);
        each_set.add_non_blocking_consumer(function.clone(), 1);

        // As `Composition::start_execution` does for composition-level inputs: both arrive
        // "instantly complete", the `each` input first so it's already there once the blocking
        // `all` input fires.
        each_set.push_items(
            items(&[10, 11]),
            true,
            &AnyShardingMode::MaxSharding,
            &mut Vec::new(),
        );
        let invocations = push(&all_set, &[1], true);

        assert_eq!(
            invocations.len(),
            2,
            "one invocation per item in the `each` input"
        );
        for invocation in &invocations {
            assert_eq!(
                invocation.input[0].items.len(),
                1,
                "the whole `all` set every time"
            );
            assert_eq!(
                invocation.input[1].items.len(),
                1,
                "one `each` item per invocation"
            );
        }
        let mut each_keys: Vec<_> = invocations
            .iter()
            .map(|inv| inv.input[1].items[0].key)
            .collect();
        each_keys.sort();
        assert_eq!(each_keys, vec![10, 11]);
    }

    #[test]
    fn add_invocation_output_completes_function_and_forwards_downstream() {
        let input_set = Arc::new(CompositionSet::new());
        let output_set = Arc::new(CompositionSet::new());
        output_set.mark_retained();
        let function = Arc::new(Function::new(
            0,
            fid("F"),
            &[Some((Sharding::All, false, 1))],
            vec![0].into(),
            vec![Some(output_set.clone())],
            vec![0],
            None,
        ));
        input_set.add_blocking_consumer(function.clone(), 0, false);

        let invocations = push(&input_set, &[1, 2], true);
        assert_eq!(invocations.len(), 1);
        assert!(
            !function.is_complete(),
            "the single invocation is still outstanding"
        );

        function.add_invocation_output(
            vec![items(&[100])],
            &AnyShardingMode::MaxSharding,
            &mut Vec::new(),
        );

        assert!(function.is_complete());
        assert_eq!(output_set.get_set().items.len(), 1);
    }

    #[test]
    fn inputs_are_released_once_all_invocations_are_created() {
        let input_set = Arc::new(CompositionSet::new());
        let function = Arc::new(Function::new(
            0,
            fid("F"),
            &[
                Some((Sharding::Each, false, 1)),
                Some((Sharding::All, false, 1)),
            ],
            vec![0, 1].into(),
            vec![None],
            vec![0, 0],
            None,
        ));
        let all_set = Arc::new(CompositionSet::new());
        input_set.add_non_blocking_consumer(function.clone(), 0);
        all_set.add_blocking_consumer(function.clone(), 1, false);

        let context = test_context();
        let shared_items = Arc::new(
            (0..3)
                .map(|key| {
                    DataItem::new_local(
                        format!("item-{key}"),
                        key,
                        LocalData {
                            ctx: context.clone(),
                            pos: Position { offset: 0, size: 0 },
                        },
                    )
                })
                .collect::<Vec<_>>(),
        );
        let mut invocations = Vec::new();
        input_set.push_items(
            shared_items,
            true,
            &AnyShardingMode::MaxSharding,
            &mut invocations,
        );
        invocations.extend(push(&all_set, &[10], true));
        assert_eq!(invocations.len(), 3);

        drop(invocations);
        assert!(!function.is_complete());
        assert_eq!(
            1,
            Arc::strong_count(&context),
            "only the invocations should hold the inputs"
        );
    }

    #[test]
    fn non_optional_empty_input_skips_invocation_but_still_completes() {
        let input_set = Arc::new(CompositionSet::new());
        let function = Arc::new(Function::new(
            0,
            fid("F"),
            &[Some((Sharding::All, false, 1))],
            vec![0].into(),
            vec![None],
            vec![0],
            None,
        ));
        input_set.add_blocking_consumer(function.clone(), 0, false);

        let invocations = push(&input_set, &[], true);
        assert!(
            invocations.is_empty(),
            "a non-optional empty input must not produce an invocation"
        );
        assert!(function.is_complete());
    }

    #[test]
    fn two_each_inputs_only_combine_once_both_have_items() {
        let set_a = Arc::new(CompositionSet::new());
        let set_b = Arc::new(CompositionSet::new());
        let function = Arc::new(Function::new(
            0,
            fid("F"),
            &[
                Some((Sharding::Each, false, 1)),
                Some((Sharding::Each, false, 1)),
            ],
            vec![0, 1].into(),
            vec![None],
            vec![0, 0],
            None,
        ));
        set_a.add_non_blocking_consumer(function.clone(), 0);
        set_b.add_non_blocking_consumer(function.clone(), 1);

        // B is still completely untouched: pushing to A alone must not create an invocation
        // (previously this would panic trying to shard an empty `each` set for B).
        let invocations = push(&set_a, &[1], false);
        assert!(
            invocations.is_empty(),
            "B has no items yet, so nothing should fire"
        );

        // Now B gets an item too: the pending combination fires.
        let invocations = push(&set_b, &[10], false);
        assert_eq!(invocations.len(), 1);
        assert_eq!(invocations[0].input[0].items.len(), 1);
        assert_eq!(invocations[0].input[0].items[0].key, 1);
        assert_eq!(invocations[0].input[1].items.len(), 1);
        assert_eq!(invocations[0].input[1].items[0].key, 10);
    }

    /// Same as `two_each_inputs_only_combine_once_both_have_items`, but pushes to the *second*
    /// input while the *first* is still untouched. `push_streaming_items` walks inputs in order
    /// and bails out as soon as it finds a non-optional empty one - here that's input 0 (A),
    /// which comes *before* input 1 (B, the one actually being pushed to), so the loop returns
    /// without ever reaching the `idx == set_idx` branch that would `mem::take` the pushed item.
    /// That must not lose the item: since a multi-param function retains its streaming inputs
    /// itself (`needs_retention`), it has already durably retained the item in its local
    /// accumulator for input 1 regardless, and a later push to A picks it back up.
    #[test]
    fn each_each_second_input_arriving_first_is_not_lost() {
        let set_a = Arc::new(CompositionSet::new());
        let set_b = Arc::new(CompositionSet::new());
        let function = Arc::new(Function::new(
            0,
            fid("F"),
            &[
                Some((Sharding::Each, false, 1)),
                Some((Sharding::Each, false, 1)),
            ],
            vec![0, 1].into(),
            vec![None],
            vec![0, 0],
            None,
        ));
        set_a.add_non_blocking_consumer(function.clone(), 0);
        set_b.add_non_blocking_consumer(function.clone(), 1);

        // B (input 1) arrives first, while A (input 0) is still completely empty.
        let invocations = push(&set_b, &[10], false);
        assert!(
            invocations.is_empty(),
            "A has no items yet, so nothing should fire"
        );

        // A arrives: B's earlier item must still be there, not silently dropped.
        let invocations = push(&set_a, &[1], false);
        assert_eq!(invocations.len(), 1);
        assert_eq!(invocations[0].input[0].items[0].key, 1);
        assert_eq!(
            invocations[0].input[1].items.len(),
            1,
            "B's earlier item must not be lost"
        );
        assert_eq!(invocations[0].input[1].items[0].key, 10);
    }
}
