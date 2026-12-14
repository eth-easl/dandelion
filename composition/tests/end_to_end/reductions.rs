use crate::common::{item, parse_composition, remote_item, run_to_completion, TestRegistry};
use composition::{AnyShardingMode, Composition};
use memory::{DataItem, DataSet};
use std::sync::Arc;

/// Large enough that two items on the same node are reduced there first.
const LARGE: usize = 1 << 30;

const REDUCE_ALL: &str =
    "reduce Sum(Cfg = all Config, In = reduceAll Numbers<Out) => (Result = Out);";

/// Builds a number item for each `(key, number, node_id)` with the given size.
fn number_items(numbers: &[(u32, i64, u64)], size: usize) -> Vec<DataItem> {
    numbers
        .iter()
        .map(|(key, n, node_id)| remote_item(&n.to_string(), *key, *node_id, size))
        .collect()
}

fn sum(items: &[DataItem]) -> i64 {
    items.iter().map(|i| i.ident.parse::<i64>().unwrap()).sum()
}

/// Sums up the numbers in the item idents with the given function application. Every invocation
/// returns its sum with the key of the first reduced item.
/// Returns the sorted `(key, sum)` results and the number of reduced items of each invocation.
fn run_sum(application: &str, numbers: Vec<DataItem>) -> (Vec<(u32, i64)>, Vec<usize>) {
    let src = format!(
        r#"
        function Sum(Cfg, In) => (Out);
        composition Test(Config, Numbers) => (Result) {{
            {application}
        }}
    "#
    );
    let registry = TestRegistry::new().with_function("Sum", &["Cfg", "In"], &["Out"]);
    let template = parse_composition(&src, "Test", &registry);
    let composition =
        Composition::from_template(&template, AnyShardingMode::MaxSharding, &registry);

    let config = DataSet::from_items(Arc::new(vec![item("c1", 0), item("c2", 1)]));
    let numbers = DataSet::from_items(Arc::new(numbers));
    let mut num_reduced = Vec::new();
    let outputs = run_to_completion(composition, vec![config, numbers], |invocation| {
        assert_eq!(
            invocation.input[0].items.len(),
            2,
            "every invocation gets the whole config"
        );
        let in_items = &invocation.input[1].items;
        num_reduced.push(in_items.len());
        let sum = sum(in_items).to_string();
        vec![Arc::new(vec![item(&sum, in_items[0].key)])]
    });

    let mut results: Vec<_> = outputs[0]
        .items
        .iter()
        .map(|i| (i.key, i.ident.parse().unwrap()))
        .collect();
    results.sort();
    (results, num_reduced)
}

#[test]
fn reduce_all_gives_the_same_result_as_all() {
    // 4 items on node 1, 5 on node 2, and 1 on node 3
    let nodes = [1, 2, 1, 2, 3, 1, 2, 1, 2, 2];
    let numbers: Vec<_> = (1..=10).zip(nodes).map(|(n, node)| (0, n, node)).collect();

    let (expected, _) = run_sum(
        "Sum(Cfg = all Config, In = all Numbers) => (Result = Out);",
        number_items(&numbers, LARGE),
    );
    assert_eq!(expected, vec![(0, 55)]);

    let (little_data, num_reduced) = run_sum(REDUCE_ALL, number_items(&numbers, 1));
    assert_eq!(little_data, expected);
    assert_eq!(num_reduced, vec![10], "only the final round");

    let (large_data, mut num_reduced) = run_sum(REDUCE_ALL, number_items(&numbers, LARGE));
    assert_eq!(large_data, expected);
    assert_eq!(
        num_reduced.pop(),
        Some(3),
        "the final round gets both partial results and the item on node 3"
    );
    num_reduced.sort();
    assert_eq!(num_reduced, vec![4, 5], "one partial invocation per node");
}

#[test]
fn reduce_keyed_gives_the_same_result_as_keyed() {
    // key 1 has 2 items on nodes 1 and 2 each and one on node 3, key 2 is only on node 1, and key 3
    // has a single item per node
    let numbers = [
        (3, 1, 1),
        (1, 2, 1),
        (2, 3, 1),
        (1, 4, 2),
        (1, 5, 3),
        (2, 6, 1),
        (1, 7, 1),
        (3, 8, 2),
        (1, 9, 2),
    ];

    let (expected, _) = run_sum(
        "Sum(Cfg = all Config, In = keyed Numbers) => (Result = Out);",
        number_items(&numbers, LARGE),
    );
    assert_eq!(expected, vec![(1, 27), (2, 9), (3, 9)]);

    let reduce_keyed =
        "reduce Sum(Cfg = all Config, In = reduceKeyed Numbers<Out) => (Result = Out);";
    let (little_data, mut num_reduced) = run_sum(reduce_keyed, number_items(&numbers, 1));
    assert_eq!(little_data, expected);
    num_reduced.sort();
    assert_eq!(num_reduced, vec![2, 2, 5], "only one invocation per key");

    let (large_data, mut num_reduced) = run_sum(reduce_keyed, number_items(&numbers, LARGE));
    assert_eq!(large_data, expected);
    let mut num_reduced_final = num_reduced.split_off(2);
    assert_eq!(num_reduced, vec![2, 2], "only key 1 is reduced per node");
    num_reduced_final.sort();
    assert_eq!(num_reduced_final, vec![2, 2, 3], "one invocation per key");
}

#[test]
fn empty_reduction_input_completes_without_result() {
    let (results, num_reduced) = run_sum(REDUCE_ALL, vec![]);
    assert!(results.is_empty());
    assert!(num_reduced.is_empty());
}

/// Reduces two inputs at once and returns both sums as seen by a following function. The outputs of
/// partial invocations are empty if `drop_partials` is set.
fn run_sum_pair(b_numbers: &[(u32, i64, u64)], drop_partials: bool) -> Vec<(i64, i64)> {
    let src = r#"
        function SumPair(A, B) => (OutA, OutB);
        function Check(A, B) => (Out);
        composition Test(X, Y) => (Result) {
            reduce SumPair(A = reduceAll X<OutA, B = optional reduceAll Y<OutB)
                => (SumX = OutA, SumY = OutB);
            Check(A = all SumX, B = optional all SumY) => (Result = Out);
        }
    "#;
    let registry = TestRegistry::new()
        .with_function("SumPair", &["A", "B"], &["OutA", "OutB"])
        .with_function("Check", &["A", "B"], &["Out"]);
    let template = parse_composition(src, "Test", &registry);
    let composition =
        Composition::from_template(&template, AnyShardingMode::MaxSharding, &registry);

    let a_numbers: Vec<_> = (1..=8).map(|n| (0, n, n as u64 % 2)).collect();
    let inputs = [&a_numbers, b_numbers]
        .map(|numbers| DataSet::from_items(Arc::new(number_items(numbers, LARGE))));
    let mut num_sum_invocations = 0;
    let mut seen = Vec::new();
    run_to_completion(composition, inputs.to_vec(), |invocation| {
        let [a, b] = [0, 1].map(|i| &invocation.input[i].items);
        if invocation.function_id.as_str() == "Check" {
            assert_eq!(num_sum_invocations, 3, "one per node and the final one");
            assert_eq!(a.len(), 1, "only the final output");
            seen.push((sum(a), sum(b)));
            return vec![Arc::new(vec![item("out", 0)])];
        }
        num_sum_invocations += 1;
        if drop_partials {
            return vec![Arc::new(vec![]), Arc::new(vec![])];
        }
        [a, b]
            .map(|items| match items.is_empty() {
                true => Arc::new(vec![]),
                false => Arc::new(vec![item(&sum(items).to_string(), 0)]),
            })
            .to_vec()
    });
    seen
}

#[test]
fn multiple_inputs_are_reduced_together() {
    let b_numbers = [(0, 10, 0), (0, 20, 1), (0, 30, 0), (0, 40, 1)];
    assert_eq!(run_sum_pair(&b_numbers, false), vec![(36, 100)]);
}

#[test]
fn empty_optional_reduce_input_is_treated_as_absent() {
    assert_eq!(run_sum_pair(&[], false), vec![(36, 0)]);
}

#[test]
fn reduction_completes_if_partial_invocations_return_nothing() {
    assert!(run_sum_pair(&[], true).is_empty());
}
