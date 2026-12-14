use std::{collections::BTreeMap, ops::Range, sync::Arc};

use log::debug;
use memory::data::{DataItem, DataSet, DataSetAccumulator, ItemData};

use crate::sharding::Sharding;

/// Minimum number of bytes on a node for which it is worth to reduce them there first.
const MIN_LOCAL_REDUCE_BYTES: usize = 2 * 1024 * 1024;

/// Maximum number of partial rounds before everything that is left is reduced at once.
const MAX_PARTIAL_ROUNDS: usize = 1;

/// Where the data of an item resides.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Location {
    Local,
    Remote(u64),
    /// The data still needs to be fetched by a system function.
    Unknown,
}

impl Location {
    fn of(item: &DataItem) -> Self {
        match &item.data {
            ItemData::Local(_) => Location::Local,
            ItemData::Remote(remote) => Location::Remote(remote.node_id),
            ItemData::Io(_) => Location::Unknown,
        }
    }
}

pub(crate) struct ReductionSet {
    /// Function input set index.
    pub(crate) input_idx: usize,
    /// Function output set index feeding back during reduction.
    output_idx: usize,
    optional: bool,
    /// Set to collect items during partial reduction rounds.
    pub(crate) partial_set: DataSetAccumulator,
}

impl ReductionSet {
    pub(crate) fn new(input_idx: usize, output_idx: usize, optional: bool) -> Self {
        ReductionSet {
            input_idx,
            output_idx,
            optional,
            partial_set: DataSetAccumulator::new(),
        }
    }
}

/// Decides which items to reduce in each partial round and collects the items for the next one.
pub(crate) struct Reduction {
    pub(crate) reduction_sets: Vec<ReductionSet>,
    remaining_partial_rounds: usize,
}

impl Reduction {
    pub(crate) fn new(reduction_sets: Vec<ReductionSet>) -> Self {
        Reduction {
            reduction_sets,
            remaining_partial_rounds: MAX_PARTIAL_ROUNDS,
        }
    }

    /// Takes the sets to partially reduce in the next round out of `inputs` and returns them.
    /// Items of those sets that are not reduced in this round are immediately pushed into the
    /// reduction set accumulator.
    /// Returns `None` and leaves the inputs untouched if no partial reduction round is required.
    pub(crate) fn next_partial_reduction(
        &mut self,
        inputs: &mut [Option<(DataSet, Sharding)>],
        min_set_bytes: &[usize],
    ) -> Option<(Vec<DataSet>, Vec<Vec<Range<usize>>>, Vec<usize>)> {
        if self.remaining_partial_rounds == 0 {
            return None;
        }
        self.remaining_partial_rounds -= 1;

        // sort by key (if keyed) and item location, so every group is a single range in each set
        let mut sorted_sets = Vec::with_capacity(self.reduction_sets.len());
        let mut group_ranges = BTreeMap::new();
        for (i, reduction_set) in self.reduction_sets.iter().enumerate() {
            let Some((set, sharding)) = &inputs[reduction_set.input_idx] else {
                sorted_sets.push(DataSet::default());
                continue;
            };
            let is_keyed = *sharding == Sharding::ReduceKeyed;
            let group_of = |item: &DataItem| (is_keyed.then_some(item.key), Location::of(item));
            let mut items = set.items.to_vec();
            items.sort_by_key(group_of);
            let mut start = 0;
            for chunk in items.chunk_by(|a, b| group_of(a) == group_of(b)) {
                let end = start + chunk.len();
                group_ranges
                    .entry(group_of(&chunk[0]))
                    .or_insert_with(|| vec![0..0; self.reduction_sets.len()])[i] = start..end;
                start = end;
            }
            sorted_sets.push(DataSet {
                items: Arc::new(items),
                num_unresolved: set.num_unresolved,
                total_size: set.total_size,
            });
        }

        let mut num_locations = BTreeMap::new();
        for (key, _) in group_ranges.keys() {
            *num_locations.entry(*key).or_insert(0) += 1;
        }
        let min_bytes = self
            .reduction_sets
            .iter()
            .map(|reduction_set| min_set_bytes[reduction_set.input_idx])
            .sum::<usize>()
            .max(MIN_LOCAL_REDUCE_BYTES);
        let (local_ranges, remaining): (Vec<_>, Vec<_>) =
            group_ranges
                .into_iter()
                .partition(|((key, location), ranges)| {
                    // the final reduction can directly run where all the data is
                    num_locations[key] > 1
                        && *location != Location::Unknown
                        && self.is_worth_reducing(&sorted_sets, ranges, min_bytes)
                });
        if local_ranges.is_empty() {
            return None;
        }
        debug!(
            "Reducing locally with {} partial invocation(s)",
            local_ranges.len()
        );

        let mut write_idcs = Vec::with_capacity(self.reduction_sets.len());
        for (i, reduction_set) in self.reduction_sets.iter_mut().enumerate() {
            inputs[reduction_set.input_idx] = None;
            for (_, ranges) in remaining.iter() {
                let items = &sorted_sets[i].items[ranges[i].clone()];
                reduction_set.partial_set.push_items(items);
            }
            write_idcs.push(reduction_set.input_idx);
        }
        let partitions = local_ranges.into_iter().map(|(_, ranges)| ranges).collect();
        Some((sorted_sets, partitions, write_idcs))
    }

    /// Checks whether the given range of each set can be reduced on its own and is large enough.
    fn is_worth_reducing(
        &self,
        sets: &[DataSet],
        ranges: &[Range<usize>],
        min_bytes: usize,
    ) -> bool {
        let mut total_bytes = 0;
        let mut has_multiple_items = false;
        for ((reduction_set, set), range) in self.reduction_sets.iter().zip(sets).zip(ranges) {
            if range.is_empty() && !reduction_set.optional {
                return false;
            }
            has_multiple_items |= range.len() > 1;
            total_bytes += set.items[range.clone()]
                .iter()
                .map(|item| item.size())
                .sum::<usize>();
        }
        has_multiple_items && total_bytes >= min_bytes
    }

    /// Collects the fed back sets of a finished partial invocation.
    pub(crate) fn add_partial_output(&mut self, output: &[Arc<Vec<DataItem>>]) {
        for reduction_set in self.reduction_sets.iter_mut() {
            if let Some(items) = output.get(reduction_set.output_idx) {
                reduction_set.partial_set.push_items(items);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dandelion_commons::SystemFunction;
    use memory::data::{IoData, RemoteData};

    const MIN: usize = MIN_LOCAL_REDUCE_BYTES;

    fn remote_item(key: u32, node_id: u64, size: usize) -> DataItem {
        let data = ItemData::Remote(RemoteData::new(node_id, 0, size));
        DataItem::new(format!("item-{key}"), key, data)
    }

    fn io_item(key: u32) -> DataItem {
        let io_data = IoData {
            original_data: Box::new(ItemData::Remote(RemoteData::new(1, 0, MIN))),
            resolved: Arc::new(Default::default()),
            function: SystemFunction::HTTP,
            set_index: 0,
        };
        DataItem::new_io(format!("item-{key}"), key, io_data)
    }

    fn keys(items: &[DataItem]) -> Vec<u32> {
        items.iter().map(|item| item.key).collect()
    }

    type Plan = (Vec<Vec<Vec<u32>>>, Vec<Vec<u32>>);

    fn plan(
        sharding: Sharding,
        inputs: Vec<(Vec<DataItem>, bool)>,
        min_set_bytes: usize,
    ) -> Option<Plan> {
        let num_inputs = inputs.len();
        let mut reduction_sets = Vec::new();
        let mut sets = Vec::new();
        for (i, (items, optional)) in inputs.into_iter().enumerate() {
            reduction_sets.push(ReductionSet::new(i, i, optional));
            let set = DataSet::from_items(Arc::new(items));
            sets.push((!set.is_empty()).then_some((set, sharding)));
        }
        let mut reduction = Reduction::new(reduction_sets);
        let (sorted_sets, partitions, write_idcs) =
            reduction.next_partial_reduction(&mut sets, &vec![min_set_bytes; num_inputs])?;
        assert_eq!(write_idcs, (0..num_inputs).collect::<Vec<_>>());

        let partials = partitions
            .iter()
            .map(|ranges| {
                sorted_sets
                    .iter()
                    .zip(ranges)
                    .map(|(set, range)| keys(&set.items[range.clone()]))
                    .collect()
            })
            .collect();
        let remaining = reduction
            .reduction_sets
            .iter()
            .map(|reduction_set| keys(&reduction_set.partial_set.clone_set().items))
            .collect();
        assert!(sets.iter().all(|set| set.is_none()));
        Some((partials, remaining))
    }

    #[test]
    fn items_are_reduced_on_the_node_they_reside_on() {
        let items = vec![
            remote_item(0, 2, MIN),
            remote_item(1, 1, MIN),
            remote_item(2, 2, MIN),
            remote_item(3, 1, MIN),
        ];
        assert_eq!(
            plan(Sharding::ReduceAll, vec![(items, false)], 0),
            Some((vec![vec![vec![1, 3]], vec![vec![0, 2]]], vec![vec![]]))
        );
    }

    #[test]
    fn nodes_with_little_data_or_a_single_item_are_left_for_the_next_round() {
        let items = vec![
            remote_item(0, 1, MIN / 2),
            remote_item(1, 1, MIN / 2),
            remote_item(2, 2, MIN / 2),
            remote_item(3, 2, MIN / 2 - 1),
            remote_item(4, 3, 2 * MIN),
        ];
        assert_eq!(
            plan(Sharding::ReduceAll, vec![(items, false)], 0),
            Some((vec![vec![vec![0, 1]]], vec![vec![2, 3, 4]]))
        );
    }

    #[test]
    fn items_without_a_known_location_are_left_for_the_next_round() {
        let items = vec![
            io_item(0),
            remote_item(1, 1, MIN),
            io_item(2),
            remote_item(3, 1, MIN),
        ];
        assert_eq!(
            plan(Sharding::ReduceAll, vec![(items, false)], 0),
            Some((vec![vec![vec![1, 3]]], vec![vec![0, 2]]))
        );
    }

    #[test]
    fn there_is_no_partial_round_if_it_is_not_worth_it() {
        let same_node = (0..4).map(|key| remote_item(key, 1, MIN)).collect();
        assert_eq!(plan(Sharding::ReduceAll, vec![(same_node, false)], 0), None);

        let one_per_node = (0..4).map(|key| remote_item(key, key as u64, MIN));
        assert_eq!(
            plan(
                Sharding::ReduceAll,
                vec![(one_per_node.collect(), false)],
                0
            ),
            None
        );

        let two_per_node: Vec<_> = (0..4)
            .map(|key| remote_item(key, key as u64 % 2, MIN))
            .collect();
        assert!(plan(
            Sharding::ReduceAll,
            vec![(two_per_node.clone(), false)],
            2 * MIN
        )
        .is_some());
        assert_eq!(
            plan(
                Sharding::ReduceAll,
                vec![(two_per_node, false)],
                2 * MIN + 1
            ),
            None
        );
    }

    #[test]
    fn nodes_need_items_in_every_non_optional_input() {
        let a = vec![
            remote_item(0, 1, MIN),
            remote_item(1, 2, MIN),
            remote_item(2, 1, MIN),
            remote_item(3, 2, MIN),
        ];
        let b = vec![remote_item(10, 1, 1)];
        assert_eq!(
            plan(
                Sharding::ReduceAll,
                vec![(a.clone(), false), (b.clone(), false)],
                0
            ),
            Some((vec![vec![vec![0, 2], vec![10]]], vec![vec![1, 3], vec![]]))
        );
        assert_eq!(
            plan(Sharding::ReduceAll, vec![(a, false), (b, true)], 0),
            Some((
                vec![vec![vec![0, 2], vec![10]], vec![vec![1, 3], vec![]]],
                vec![vec![], vec![]]
            ))
        );
    }

    #[test]
    fn keyed_items_are_reduced_per_key_and_node() {
        let items = vec![
            remote_item(2, 1, MIN),
            remote_item(1, 2, MIN),
            remote_item(1, 1, MIN),
            remote_item(2, 2, MIN),
            remote_item(1, 2, MIN),
            remote_item(2, 1, MIN),
            remote_item(1, 1, MIN),
        ];
        assert_eq!(
            plan(Sharding::ReduceKeyed, vec![(items, false)], 0),
            Some((
                vec![vec![vec![1, 1]], vec![vec![1, 1]], vec![vec![2, 2]]],
                vec![vec![2]]
            ))
        );
    }

    #[test]
    fn keys_on_a_single_node_or_with_little_data_are_left_for_the_next_round() {
        let single_node = [remote_item(1, 1, MIN), remote_item(1, 1, MIN)];
        let little_data = [
            remote_item(2, 1, MIN / 4),
            remote_item(2, 1, MIN / 4),
            remote_item(2, 2, MIN / 4),
        ];
        let mut items = [&single_node[..], &little_data[..]].concat();
        assert_eq!(
            plan(Sharding::ReduceKeyed, vec![(items.clone(), false)], 0),
            None,
            "the data of different keys on a node does not add up"
        );

        items.extend([
            remote_item(3, 1, MIN),
            remote_item(3, 2, MIN),
            remote_item(3, 2, MIN),
        ]);
        assert_eq!(
            plan(Sharding::ReduceKeyed, vec![(items, false)], 0),
            Some((vec![vec![vec![3, 3]]], vec![vec![1, 1, 2, 2, 2, 3]]))
        );
    }
}
