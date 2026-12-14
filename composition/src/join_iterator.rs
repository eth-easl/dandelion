use std::{mem, ops::Range, sync::Arc, vec};

use log::debug;
use memory::data::{DataItem, DataSet, DataSetAccumulator};

use crate::sharding::{AnySetGroup, JoinStrategy, Sharding};

pub(crate) trait JoinIterator {
    /// Reduces the parallelism of all `AnyIterators` in the iterator chain by combining some sets.
    /// We expect this function is only called once, otherwise, we could end up with unevenly
    /// distributed or completely messed up groups.
    fn reduce_any_partitions(&mut self, any_parallelisms: Vec<AnySetGroup>);

    /// Fills the given composition set vector with the current iterator state.
    /// This is undefined behaviour if the previous `advance` call returned `false`.
    fn fill_in(&mut self, to_fill: &mut Vec<DataSet>);

    /// Advances the iterator by one.
    /// An `advance` call following an `advance` that returned `false` always returns `false`.
    /// A `fill_in` call after an `advance` that returned `false` is undefined behaviour.
    fn advance(&mut self) -> bool;
}

/// Implements the JoinIterator for the `all` sharding.
pub(crate) struct SetAllIterator {
    left: Option<Box<dyn JoinIterator>>,
    set: DataSet,
    write_idx: usize,
}

impl SetAllIterator {
    #[allow(clippy::new_ret_no_self)]
    pub(crate) fn new(
        left: Option<Box<dyn JoinIterator>>,
        set: DataSet,
        write_idx: usize,
    ) -> Option<Box<dyn JoinIterator>> {
        // Composition sets should be guaranteed to have at least 1 item in them.
        debug_assert_ne!(0, set.items.len());
        Some(Box::new(Self {
            left,
            set,
            write_idx,
        }))
    }
}

impl JoinIterator for SetAllIterator {
    fn reduce_any_partitions(&mut self, any_parallelisms: Vec<AnySetGroup>) {
        if let Some(left) = self.left.as_mut() {
            left.reduce_any_partitions(any_parallelisms);
        } else {
            debug_assert!(any_parallelisms.is_empty());
        }
    }

    fn fill_in(&mut self, to_fill: &mut Vec<DataSet>) {
        to_fill[self.write_idx] = self.set.clone();
        if let Some(left) = &mut self.left {
            left.fill_in(to_fill);
        }
    }

    fn advance(&mut self) -> bool {
        if let Some(left) = &mut self.left {
            left.advance()
        } else {
            false
        }
    }
}

/// Implements the JoinIterator for the `each` sharding.
pub(crate) struct SetEachIterator {
    left: Option<Box<dyn JoinIterator>>,
    items: Arc<Vec<DataItem>>,
    item_idx: usize,
    write_idx: usize,
}

impl SetEachIterator {
    #[allow(clippy::new_ret_no_self)]
    pub(crate) fn new(
        left: Option<Box<dyn JoinIterator>>,
        set: DataSet,
        write_idx: usize,
    ) -> (Option<Box<dyn JoinIterator>>, usize) {
        // Composition sets should be guaranteed to have at least 1 item in them.
        debug_assert_ne!(0, set.items.len());

        let num_items = set.items.len();
        let it: Option<Box<dyn JoinIterator>> = Some(Box::new(Self {
            left,
            items: set.items,
            item_idx: 0,
            write_idx,
        }));
        (it, num_items)
    }
}

impl JoinIterator for SetEachIterator {
    fn reduce_any_partitions(&mut self, any_parallelisms: Vec<AnySetGroup>) {
        if let Some(left) = self.left.as_mut() {
            left.reduce_any_partitions(any_parallelisms);
        } else {
            debug_assert!(any_parallelisms.is_empty());
        }
    }

    fn fill_in(&mut self, to_fill: &mut Vec<DataSet>) {
        debug_assert!(self.item_idx < self.items.len());
        let item = self.items[self.item_idx].clone();
        let num_unresolved = if item.is_local() { 0 } else { 1 };
        let total_size = item.size();
        to_fill[self.write_idx] = DataSet {
            items: Arc::new(vec![item]),
            num_unresolved,
            total_size,
        };
        if let Some(left) = &mut self.left {
            left.fill_in(to_fill);
        }
    }

    fn advance(&mut self) -> bool {
        if self.item_idx + 1 < self.items.len() {
            self.item_idx += 1;
            true
        } else {
            if let Some(left) = &mut self.left {
                if left.advance() {
                    self.item_idx = 0;
                    true
                } else {
                    // set sets_idx to len so we can't accidentally copy something
                    self.item_idx = self.items.len();
                    false
                }
            } else {
                false
            }
        }
    }
}

/// Implements the JoinIterator for the `keyed` sharding.
/// NOTE: We assume all `key`/`anyKey` sharded sets to precede all other sharded sets in the join
///       order. As a result, the `SetKeyIterator` takes a reference another `SetKeyIterator` for
///       the left instead of a more general `JoinIterator`.
pub(crate) struct SetKeyIterator {
    left: Option<Box<SetKeyIterator>>,
    items: Arc<Vec<DataItem>>,
    key_groups: Vec<(u32, Range<usize>)>,
    key_groups_idx: usize,
    key: u32,
    strategy: JoinStrategy,
    write_idx: usize,
}

fn key_set_intersect(curr_keys: &mut Vec<u32>, new_key_groups: &[(u32, Range<usize>)]) {
    let mut write_idx = 0;
    let mut j = 0;

    for i in 0..curr_keys.len() {
        let val = curr_keys[i];
        while j < new_key_groups.len() && new_key_groups[j].0 < val {
            j += 1;
        }

        if j < new_key_groups.len() && new_key_groups[j].0 == val {
            curr_keys[write_idx] = val;
            write_idx += 1;
            j += 1;
        }
    }

    curr_keys.truncate(write_idx);
}

fn key_set_union(curr_keys: &mut Vec<u32>, new_key_groups: &[(u32, Range<usize>)]) {
    if new_key_groups.is_empty() {
        return;
    } else if curr_keys.is_empty() {
        return *curr_keys = new_key_groups.iter().map(|(k, _)| *k).collect();
    }

    // using a new vector is more compute efficient but uses more memory than doing it in-place
    let mut result = Vec::with_capacity(curr_keys.len() + new_key_groups.len());
    let (mut i, mut j) = (0, 0);

    while i < curr_keys.len() && j < new_key_groups.len() {
        if curr_keys[i] < new_key_groups[j].0 {
            result.push(curr_keys[i]);
            i += 1;
        } else if curr_keys[i] > new_key_groups[j].0 {
            result.push(new_key_groups[j].0);
            j += 1;
        } else {
            result.push(curr_keys[i]);
            i += 1;
            j += 1;
        }
    }

    // push remaining elements from whichever vec isn't empty
    result.extend_from_slice(&curr_keys[i..]);
    result.extend(new_key_groups[j..].iter().map(|(k, _)| k));

    *curr_keys = result;
}

impl SetKeyIterator {
    /// Computes the key_groups (index ranges) that combine all items with the same key and sets the
    /// index to the first valid element based on the join strategy.
    pub(crate) fn new(
        mut left: Option<Box<SetKeyIterator>>,
        set: DataSet,
        strategy: JoinStrategy,
        write_idx: usize,
        join_group_key_set: &mut Vec<u32>,
    ) -> Option<Box<SetKeyIterator>> {
        let mut key_groups = Vec::new();
        let mut start_idx = 0;
        for chunk in set.items.chunk_by(|a, b| a.key == b.key) {
            let key = chunk[0].key;
            let end_idx = start_idx + chunk.len();
            key_groups.push((key, start_idx..end_idx));
            start_idx = end_idx;
        }

        // handle empty set
        if key_groups.is_empty() {
            match strategy {
                JoinStrategy::Left | JoinStrategy::Outer => (),
                _ => join_group_key_set.clear(),
            };
            return left;
        }

        let mut key_groups_idx = 0;
        let mut key = key_groups[0].0;
        if let Some(left_it) = &mut left {
            match strategy {
                JoinStrategy::Inner => {
                    key_set_intersect(join_group_key_set, &key_groups);

                    while key_groups_idx < key_groups.len() && key != left_it.key {
                        if key < left_it.key {
                            key_groups_idx += 1;
                            if key_groups_idx < key_groups.len() {
                                key = key_groups[key_groups_idx].0;
                            }
                        } else {
                            if !left_it.advance() {
                                key_groups_idx = key_groups.len();
                            }
                        }
                    }
                    if key_groups_idx == key_groups.len() {
                        return None;
                    }
                }
                JoinStrategy::Left => {
                    // -> join_group_key_set remains the same
                    while key_groups_idx < key_groups.len()
                        && key_groups[key_groups_idx].0 < left_it.key
                    {
                        key_groups_idx += 1;
                    }
                    key = left_it.key;
                    if key_groups_idx == key_groups.len() {
                        return left;
                    }
                }
                JoinStrategy::Outer => {
                    key_set_union(join_group_key_set, &key_groups);
                    if left_it.key < key {
                        key = left_it.key;
                    }
                }
                JoinStrategy::Right => {
                    *join_group_key_set = key_groups.iter().map(|(k, _)| *k).collect();
                    // move left up to the first key of this set, so a match is not missed
                    while left_it.key < key && left_it.advance() {}
                }
                JoinStrategy::Cross => {
                    *join_group_key_set = key_groups.iter().map(|(k, _)| *k).collect()
                    // -> already has the correct key set
                }
            }
        } else {
            match strategy {
                JoinStrategy::Inner | JoinStrategy::Left => {
                    join_group_key_set.clear();
                    return None;
                }
                _ => *join_group_key_set = key_groups.iter().map(|(k, _)| *k).collect(),
            }
        }

        Some(Box::new(Self {
            left,
            items: set.items,
            key_groups,
            key_groups_idx,
            key,
            strategy,
            write_idx,
        }))
    }
}

impl JoinIterator for SetKeyIterator {
    fn reduce_any_partitions(&mut self, any_parallelisms: Vec<AnySetGroup>) {
        debug_assert!(any_parallelisms.is_empty());
    }

    fn fill_in(&mut self, to_fill: &mut Vec<DataSet>) {
        // NOTE: for this iterator `self.key_groups_idx` may be equals to `self.key_groups.len()`
        //       (e.g. a right join might advance the left to this point if there is no matching
        //       left key for the right one)
        let fill_this_set = self.key_groups_idx < self.key_groups.len()
            && self.key == self.key_groups[self.key_groups_idx].0;
        if fill_this_set {
            let item_list = self.items[self.key_groups[self.key_groups_idx].1.clone()].to_vec();
            let mut num_unresolved = 0;
            let mut total_size = 0;
            for item in item_list.iter() {
                if !item.is_local() {
                    num_unresolved += 1;
                }
                total_size += item.size();
            }
            to_fill[self.write_idx] = DataSet {
                items: Arc::new(item_list),
                num_unresolved,
                total_size,
            };
        }
        if let Some(left) = &mut self.left {
            match self.strategy {
                // modes for which always want left to fill in
                JoinStrategy::Cross | JoinStrategy::Left => left.fill_in(to_fill),
                // only want to fill left if it is the one with the current key
                JoinStrategy::Outer => {
                    if self.key == left.key {
                        left.fill_in(to_fill)
                    }
                }
                // only want left to fill if this iterator has filled something in
                JoinStrategy::Inner => {
                    if fill_this_set {
                        left.fill_in(to_fill)
                    }
                }
                // only want left to fill if this iterator has filled and the keys match
                JoinStrategy::Right => {
                    if fill_this_set && self.key == left.key {
                        left.fill_in(to_fill)
                    }
                }
            }
        };
    }

    fn advance(&mut self) -> bool {
        if self.key_groups_idx >= self.key_groups.len() {
            return false;
        }

        if let Some(left) = &mut self.left {
            match self.strategy {
                JoinStrategy::Inner => {
                    // advance both at least once for inner
                    // left is advanced on checking (after checking right can stil be advanced)
                    // right is advanced after
                    self.key_groups_idx += 1;
                    if self.key_groups_idx >= self.key_groups.len() || !left.advance() {
                        self.key_groups_idx = self.key_groups.len();
                        return false;
                    }
                    self.key = self.key_groups[self.key_groups_idx].0;
                    while self.key != left.key {
                        if self.key > left.key {
                            if !left.advance() {
                                self.key_groups_idx = self.key_groups.len();
                                return false;
                            }
                        // need to advance right and are able to do so
                        } else if self.key < left.key {
                            self.key_groups_idx += 1;
                            if self.key_groups_idx >= self.key_groups.len() {
                                self.key_groups_idx = self.key_groups.len();
                                return false;
                            } else {
                                self.key = self.key_groups[self.key_groups_idx].0;
                            }
                        }
                    }
                    true
                }
                JoinStrategy::Left => {
                    // advance left and see if we can match
                    if left.advance() {
                        while self.key_groups_idx + 1 < self.key_groups.len()
                            && self.key_groups[self.key_groups_idx].0 < left.key
                        {
                            self.key_groups_idx += 1;
                        }
                        // after this the key is guaranteed to be equal to the left key or bigger
                        // so if the keys match that will be fine for copy in, otherwise this will be skipped
                        // if the key already equal or bigger, it was not advanced
                        self.key = left.key;
                        true
                    } else {
                        self.key_groups_idx = self.key_groups.len();
                        false
                    }
                }
                JoinStrategy::Right => {
                    self.key_groups_idx += 1;
                    if self.key_groups_idx >= self.key_groups.len() {
                        self.key_groups_idx = self.key_groups.len();
                        return false;
                    }
                    self.key = self.key_groups[self.key_groups_idx].0;
                    while self.key > left.key {
                        if !left.advance() {
                            break;
                        }
                    }
                    true
                }
                JoinStrategy::Outer => {
                    let current_self_key = self.key_groups[self.key_groups_idx].0;
                    let right_can_be_advanced = self.key_groups_idx + 1 < self.key_groups.len();
                    // check if one of the already known keys is bigger, if so we know we can adavance
                    if self.key < left.key {
                        // last key was set from right, since left is bigger
                        debug_assert_eq!(self.key, current_self_key);
                        // if right can be advance it should be advanced, otherwise just set key to left one
                        if right_can_be_advanced {
                            self.key_groups_idx += 1;
                            // new right might still be smaller than left key
                            self.key = u32::min(self.key_groups[self.key_groups_idx].0, left.key);
                        } else {
                            self.key = left.key;
                        }
                        true
                    } else if self.key < current_self_key {
                        // the last key was set from left, since right is bigger
                        debug_assert_eq!(self.key, left.key);
                        // if left can be advanced it should be, if not move
                        if left.advance() {
                            // new left key might still be smaller than right
                            self.key = u32::min(self.key_groups[self.key_groups_idx].0, left.key);
                        } else {
                            // left did not advance, so set key to current right key
                            self.key = current_self_key;
                            self.left = None; // asserts that left.advance() is not called again
                        }
                        true
                    } else if self.key == left.key && self.key == current_self_key {
                        // both keys are the same, so advance any that are possible to advance and take new key from there
                        let left_advance_success = left.advance();
                        if right_can_be_advanced {
                            self.key_groups_idx += 1;
                        }
                        match (right_can_be_advanced, left_advance_success) {
                            (true, true) => {
                                self.key =
                                    u32::min(self.key_groups[self.key_groups_idx].0, left.key);
                                true
                            }
                            (true, false) => {
                                self.key = self.key_groups[self.key_groups_idx].0;
                                true
                            }
                            (false, true) => {
                                self.key = left.key;
                                true
                            }
                            (false, false) => {
                                self.key_groups_idx = self.key_groups.len();
                                false
                            }
                        }
                    } else {
                        // the key is already set to the bigger of the two current keys, try to advance that one
                        if current_self_key == left.key {
                            let did_advance = left.advance();
                            self.key = left.key;
                            did_advance
                        } else {
                            if right_can_be_advanced {
                                self.key_groups_idx += 1;
                                self.key = self.key_groups[self.key_groups_idx].0;
                            }
                            right_can_be_advanced
                        }
                    }
                }
                JoinStrategy::Cross => {
                    if self.key_groups_idx + 1 < self.key_groups.len() {
                        self.key_groups_idx += 1;
                        self.key = self.key_groups[self.key_groups_idx].0;
                        true
                    } else if left.advance() {
                        self.key_groups_idx = 0;
                        self.key = self.key_groups[0].0;
                        true
                    } else {
                        // set right index to len so we can't accidentally copy something
                        self.key_groups_idx = self.key_groups.len();
                        false
                    }
                }
            }
        } else {
            if self.key_groups_idx + 1 >= self.key_groups.len() {
                self.key_groups_idx = self.key_groups.len();
                false
            } else {
                // advancing only makes sense for certain modes here
                if self.strategy == JoinStrategy::Right
                    || self.strategy == JoinStrategy::Outer
                    || self.strategy == JoinStrategy::Cross
                {
                    self.key_groups_idx += 1;
                    self.key = self.key_groups[self.key_groups_idx].0;
                    true
                } else {
                    panic!("Should never have join iterator with left or inner that has None for the left value");
                }
            }
        }
    }
}

/// Implements the JoinIterator for the `any` shardings. This could be a single `AnyEach` sharding
/// or a chain of joined `AnyKey` shardings.
///
/// Under the hood we first generate all sets using the `SetEachIterator` or `SetKeyIterators` and
/// save them in the `set_groups`. Once we know the degree to which this any sharding should be
/// parallelized we combine the sets into equally distributed groups using the
/// `reduce_any_parallelism` function.
///
/// NOTE: The `AnyIterator` assumes none of its sets that are cross-joined. For two cross-joined
///       `any` sets create two separate `AnyIterator` instances, one for each of the sets.
pub(crate) struct AnyIterator {
    left: Option<Box<dyn JoinIterator>>,
    set_groups: Vec<Vec<DataSet>>,
    set_groups_idx: usize,
    write_idcs: Vec<usize>,
    // used to make sure the groups of the largest set are of a given minimum size
    // use a `min_set_bytes` of 0 to disable
    min_set_bytes: usize,
    largest_set_idx: usize,
}

impl AnyIterator {
    /// Creates a new `AnyIterator` generating the maximum number of sharded sets for this any set
    /// group. The number of total partitions can then be reduced using the `reduce_any_parallelism`
    /// over all iterators.
    ///
    /// Returns the corresponding a tuple of the `JoinIterator`, the largest set size (after
    /// joining), the corresponding minimum set size, and the maximum possible number of partitions.
    /// If the iterator is empty, i.e. won't produce any sets, it returns the left `JoinIterator`
    /// (and zeros for the other values).
    #[allow(clippy::new_ret_no_self)]
    pub(crate) fn new(
        left: Option<Box<dyn JoinIterator>>,
        sets: Vec<DataSet>,
        strategies: Vec<JoinStrategy>,
        write_idcs: Vec<usize>,
        sharding: Sharding,
        min_set_bytes: &[usize],
    ) -> (Option<Box<dyn JoinIterator>>, usize, usize, usize) {
        let num_sets = sets.len();
        debug_assert!(num_sets > 0);

        // build the iterators to generate all sets so we can then group them
        let mut inner_join_it = None;
        if sharding == Sharding::AnyEach {
            debug_assert_eq!(num_sets, 1);
            (inner_join_it, _) =
                SetEachIterator::new(inner_join_it, sets.into_iter().next().unwrap(), 0);
        } else {
            debug_assert!(matches!(sharding, Sharding::AnyKeyed(_)));
            let mut inner_key_it = None;
            for (i, set) in sets.into_iter().enumerate() {
                let strategy = if i > 0 {
                    strategies[i - 1]
                } else {
                    JoinStrategy::Cross
                };
                let mut empty: Vec<u32> = vec![]; // can ignore join key set
                inner_key_it = SetKeyIterator::new(inner_key_it, set, strategy, i, &mut empty);
            }
            inner_join_it = inner_key_it.map(|i| i as Box<dyn JoinIterator>);
        }

        if let Some(mut it) = inner_join_it {
            let mut total_sizes = Vec::with_capacity(num_sets);
            let mut inner_sharding = Vec::new();

            // generate all sets
            let mut first_sets = Vec::with_capacity(num_sets);
            first_sets.resize(num_sets, DataSet::default());
            it.fill_in(&mut first_sets);
            for set in first_sets.iter() {
                total_sizes.push(set.total_size);
            }
            inner_sharding.push(first_sets);
            while it.advance() {
                let mut next_sets = Vec::with_capacity(num_sets);
                next_sets.resize(num_sets, DataSet::default());
                it.fill_in(&mut next_sets);
                for (i, set) in next_sets.iter().enumerate() {
                    total_sizes[i] += set.total_size;
                }
                inner_sharding.push(next_sets);
            }
            let max_parallelism = inner_sharding.len();

            // TODO: for multiple joined sets we still only check the minimum set byte size for the
            //       the largest set -> fix this such that every group fullfills at least one of the
            //       minimums
            let (largest_set_idx, largest_set_size) = total_sizes
                .iter()
                .enumerate()
                .max_by_key(|&(_, s)| s)
                .unwrap();
            (
                Some(Box::new(Self {
                    left,
                    set_groups: inner_sharding,
                    set_groups_idx: 0,
                    write_idcs,
                    min_set_bytes: min_set_bytes[largest_set_idx],
                    largest_set_idx,
                })),
                *largest_set_size,
                min_set_bytes[largest_set_idx],
                max_parallelism,
            )
        } else {
            // no inner join iterator was built -> this iterator will no produce any sets
            (left, 0, 0, 0)
        }
    }
}

impl JoinIterator for AnyIterator {
    fn reduce_any_partitions(&mut self, mut any_parallelisms: Vec<AnySetGroup>) {
        let parallelism = any_parallelisms
            .pop()
            .expect("Ran out of any_parallelisms.")
            .target_partitions();

        // can only group into at most the same number of groups than we currently have
        debug_assert!(parallelism <= self.set_groups.len());

        // using a target parallelism of 0 implies we do not reduce this parallelism (also not based
        // on `min_set_bytes`) -> this is important for system function reference sets which have size 0
        if parallelism > 0 && (self.min_set_bytes > 0 || parallelism < self.set_groups.len()) {
            // split them into even groups
            let num_sets = self.set_groups[0].len();
            let mut new_set_groups = Vec::with_capacity(parallelism);
            let base_size = self.set_groups.len() / parallelism;
            let remainder = self.set_groups.len() % parallelism;
            // If a min_set_bytes is given we make sure the set groups of the largest set have at least
            // that size. This might lead to less groups than the `any_parallelism` given.
            // We sort the set_groups by size to get a more even partitioning in most cases.
            if self.min_set_bytes > 0 {
                self.set_groups.sort_by(|a, b| {
                    a[self.largest_set_idx]
                        .total_size
                        .cmp(&b[self.largest_set_idx].total_size)
                });

                let mut curr_idx = 0;
                let mut min_end_idx = 0;
                for group_idx in 0..parallelism {
                    if curr_idx >= self.set_groups.len() {
                        break;
                    }
                    let extra = if group_idx < remainder { 1 } else { 0 };
                    min_end_idx = min_end_idx + base_size + extra;

                    let mut set_group = Vec::with_capacity(num_sets);
                    set_group.resize(num_sets, DataSet::default());

                    // iterate through largest set until we have reached at least the min_end_idx and the
                    // set is at least self.min_set_bytes big
                    let start_idx = curr_idx;
                    {
                        let mut accum = DataSetAccumulator::new();
                        let mut curr_set_size = 0;
                        while curr_idx < self.set_groups.len()
                            && (curr_idx < min_end_idx || curr_set_size < self.min_set_bytes)
                        {
                            curr_set_size +=
                                self.set_groups[curr_idx][self.largest_set_idx].total_size;
                            accum.push_set(mem::take(
                                &mut self.set_groups[curr_idx][self.largest_set_idx],
                            ));
                            curr_idx += 1;
                        }
                        set_group[self.largest_set_idx] = accum.collect();
                    }

                    // create the set group for all other sets
                    for (set_idx, group_set) in set_group.iter_mut().enumerate() {
                        if set_idx == self.largest_set_idx {
                            continue;
                        }
                        let mut accum = DataSetAccumulator::new();
                        for i in start_idx..curr_idx {
                            accum.push_set(mem::take(&mut self.set_groups[i][set_idx]));
                        }
                        *group_set = accum.collect();
                    }
                    new_set_groups.push(set_group);
                }
            } else {
                // If no min_set_bytes is given we create even groups based on the number of items per set
                // ignoring any item/set sizes.
                let mut start_idx = 0;
                for group_idx in 0..parallelism {
                    let extra = if group_idx < remainder { 1 } else { 0 };
                    let end_idx = start_idx + base_size + extra;

                    let mut set_group = Vec::with_capacity(num_sets);
                    for set_idx in 0..num_sets {
                        let mut accum = DataSetAccumulator::new();
                        for i in start_idx..end_idx {
                            accum.push_set(mem::take(&mut self.set_groups[i][set_idx]));
                        }
                        set_group.push(accum.collect());
                    }
                    new_set_groups.push(set_group);
                    start_idx = end_idx;
                }
            }
            debug!(
                "Reduced partitions from {} to {}",
                self.set_groups.len(),
                new_set_groups.len()
            );
            self.set_groups = new_set_groups;
        }

        if let Some(left) = self.left.as_mut() {
            left.reduce_any_partitions(any_parallelisms);
        } else {
            debug_assert!(any_parallelisms.is_empty());
        }
    }

    fn fill_in(&mut self, to_fill: &mut Vec<DataSet>) {
        debug_assert!(self.set_groups_idx < self.set_groups.len());
        for (i, write_idx) in self.write_idcs.iter().enumerate() {
            to_fill[*write_idx] = self.set_groups[self.set_groups_idx][i].clone();
        }
        if let Some(left) = &mut self.left {
            left.fill_in(to_fill);
        }
    }

    fn advance(&mut self) -> bool {
        self.set_groups_idx += 1;
        if self.set_groups_idx < self.set_groups.len() {
            true
        } else {
            if let Some(left) = &mut self.left {
                if left.advance() {
                    self.set_groups_idx = 0;
                    true
                } else {
                    // set key_groups_idx to len so we can't accidentally copy something
                    self.set_groups_idx = self.set_groups.len();
                    false
                }
            } else {
                false
            }
        }
    }
}

/// Implements the JoinIterator for the partial invocations of a reduction.
/// The sets are partitioned together, i.e. each partition gets one range of every set.
pub(crate) struct SetReduceIterator {
    left: Option<Box<dyn JoinIterator>>,
    set_groups: Vec<Vec<DataSet>>,
    set_groups_idx: usize,
    write_idcs: Vec<usize>,
}

impl SetReduceIterator {
    /// Takes the sorted sets and for every partition the item range of each set.
    #[allow(clippy::new_ret_no_self)]
    pub(crate) fn new(
        left: Option<Box<dyn JoinIterator>>,
        sets: Vec<DataSet>,
        partitions: Vec<Vec<Range<usize>>>,
        write_idcs: Vec<usize>,
    ) -> Option<Box<dyn JoinIterator>> {
        debug_assert_ne!(0, partitions.len());
        debug_assert_eq!(sets.len(), write_idcs.len());

        let mut set_groups = Vec::with_capacity(partitions.len());
        for ranges in partitions {
            let mut set_group = Vec::with_capacity(sets.len());
            for (set, range) in sets.iter().zip(ranges) {
                set_group.push(DataSet::from_items(Arc::new(set.items[range].to_vec())));
            }
            set_groups.push(set_group);
        }
        Some(Box::new(Self {
            left,
            set_groups,
            set_groups_idx: 0,
            write_idcs,
        }))
    }
}

impl JoinIterator for SetReduceIterator {
    fn reduce_any_partitions(&mut self, any_parallelisms: Vec<AnySetGroup>) {
        if let Some(left) = self.left.as_mut() {
            left.reduce_any_partitions(any_parallelisms);
        } else {
            debug_assert!(any_parallelisms.is_empty());
        }
    }

    fn fill_in(&mut self, to_fill: &mut Vec<DataSet>) {
        debug_assert!(self.set_groups_idx < self.set_groups.len());
        for (i, write_idx) in self.write_idcs.iter().enumerate() {
            to_fill[*write_idx] = self.set_groups[self.set_groups_idx][i].clone();
        }
        if let Some(left) = &mut self.left {
            left.fill_in(to_fill);
        }
    }

    fn advance(&mut self) -> bool {
        if self.set_groups_idx + 1 < self.set_groups.len() {
            self.set_groups_idx += 1;
            return true;
        }
        if let Some(left) = &mut self.left {
            if left.advance() {
                self.set_groups_idx = 0;
                return true;
            }
        }
        // set set_groups_idx to the end so we can't accidentally copy something
        self.set_groups_idx = self.set_groups.len();
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use memory::{data::Position, Context, LocalData};

    /// A small real context for tests; the composition layer only tracks items, it never reads
    /// their bytes, so any context of sufficient size will do.
    fn test_context() -> Arc<Context> {
        use memory::context::read_only::ReadOnlyContext;
        Arc::new(ReadOnlyContext::from_boxed(vec![0u8; 4096].into_boxed_slice()).expect("context"))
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

    fn sized_item(key: u32, size: usize) -> DataItem {
        DataItem::new_local(
            format!("item-{key}"),
            key,
            LocalData {
                ctx: test_context(),
                pos: Position { offset: 0, size },
            },
        )
    }

    fn keys(set: &DataSet) -> Vec<u32> {
        set.items.iter().map(|item| item.key).collect()
    }

    #[test]
    fn set_all_iterator_yields_the_whole_set_exactly_once() {
        let set = DataSet::from_items(Arc::new(vec![item(1), item(2)]));
        let mut iter = SetAllIterator::new(None, set, 0).unwrap();

        let mut out = vec![DataSet::default()];
        iter.fill_in(&mut out);
        assert_eq!(out[0].items.len(), 2);
        assert!(!iter.advance(), "an `all` set only ever produces one group");
    }

    #[test]
    fn set_each_iterator_yields_one_item_per_advance() {
        let set = DataSet::from_items(Arc::new(vec![item(1), item(2), item(3)]));
        let (iter_opt, partitions) = SetEachIterator::new(None, set, 0);
        assert_eq!(partitions, 3);
        let mut iter = iter_opt.unwrap();

        let mut seen = Vec::new();
        loop {
            let mut out = vec![DataSet::default()];
            iter.fill_in(&mut out);
            assert_eq!(out[0].items.len(), 1, "each group holds exactly one item");
            seen.push(out[0].items[0].key);
            if !iter.advance() {
                break;
            }
        }
        assert_eq!(seen, vec![1, 2, 3]);
    }

    #[test]
    fn any_iterator_reduces_to_the_requested_partition_count() {
        let items: Vec<_> = (0..4).map(|k| sized_item(k, 10)).collect();
        let total_size: usize = items.iter().map(|i| i.size()).sum();
        let set = DataSet::from_items(Arc::new(items));

        let (iter_opt, largest_set_size, _min_set_size, max_partitions) =
            AnyIterator::new(None, vec![set], vec![], vec![0], Sharding::AnyEach, &[0]);
        assert_eq!(max_partitions, 4);
        assert_eq!(largest_set_size, total_size);

        let mut iter = iter_opt.unwrap();
        // A non-zero-size group starts out wanting exactly 1 partition (see `AnySetGroup::new`),
        // so this collapses all 4 original groups into one.
        iter.reduce_any_partitions(vec![AnySetGroup::new(largest_set_size, 0, max_partitions)]);

        let mut out = vec![DataSet::default()];
        iter.fill_in(&mut out);
        assert_eq!(
            out[0].items.len(),
            4,
            "all 4 items should have been merged into one group"
        );
        assert!(!iter.advance());
    }

    #[test]
    fn set_reduce_iterator_pairs_the_partitions_of_all_sets() {
        let all_set = DataSet::from_items(Arc::new(vec![item(100), item(101)]));
        let mut iter = SetReduceIterator::new(
            SetAllIterator::new(None, all_set, 1),
            vec![
                DataSet::from_items(Arc::new((0..5).map(item).collect())),
                DataSet::from_items(Arc::new((10..12).map(item).collect())),
            ],
            vec![vec![0..2, 0..1], vec![2..5, 1..2]],
            vec![0, 2],
        )
        .unwrap();

        let mut seen = Vec::new();
        loop {
            let mut out = vec![DataSet::default(); 3];
            iter.fill_in(&mut out);
            seen.push(out.iter().map(keys).collect::<Vec<_>>());
            if !iter.advance() {
                break;
            }
        }
        assert_eq!(
            seen,
            vec![
                vec![vec![0, 1], vec![100, 101], vec![10]],
                vec![vec![2, 3, 4], vec![100, 101], vec![11]],
            ]
        );
        assert!(!iter.advance());
    }
}
