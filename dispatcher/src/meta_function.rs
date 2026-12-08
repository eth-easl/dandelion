use composition::{CompositionTemplate, MetaApplication, Registry};
use dandelion_commons::{
    err_dandelion, DandelionError, DandelionResult, FunctionId, FunctionRegistryError,
};
use memory::{context::ContextTrait, DataItem, DataSet, ItemData};
use std::sync::Arc;

/// Input set of a planner with one item per data input of the application, in application order.
/// Each item is named after the set in the applying composition, has its position as key and holds
/// the SetMetadata of the set, encoded as described there.
pub const INPUT_METADATA_SET: &str = "__dandelion_metadata_in";
/// Input set of a planner with one empty item per output of the application, in application order.
/// Each item is named after the set in the applying composition and has its position as key.
pub const OUTPUT_METADATA_SET: &str = "__dandelion_metadata_out";
/// Name of the first output set of a planner, holding one item with the source of the composition
/// to run in place of the metafunction.
pub const COMPOSITION_SET: &str = "composition";
/// TODO: this is a temporary hack to allow a metafunction planner to output an arbitrary amount of sets since currently output sets must be defined before function invocation. 
/// TODO: Allow guest metafunction planner to create arbitrary sets, which are created on the platform-side after function execution 
/// Name of the second output set of a planner, holding the items of the additional input sets it
/// passes to the composition. Additional input sets follow the data inputs in the composition's
/// input sets, and their number is given by the composition. An item with the ident
/// `<index>:<ident>`, with index in decimal, is put into the additional input set at index with the
/// ident `<ident>`. Items without an index are put into the first additional input set with their
/// ident unchanged. Items keep their key and their order within a set, additional input sets
/// without items are empty.
pub const PLAN_INPUTS_SET: &str = "plan_inputs";
/// Separates the index of the additional input set from the ident of an item in the
/// '{PLAN_INPUTS_SET}' set.
pub const PLAN_INPUT_INDEX_SEPARATOR: char = ':';

/// The set metadata provided to a metafunction planner per set
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetMetadata {
    /// Number of items in the set.
    pub item_count: u64,
    /// Summed size in bytes of the items whose size is already known.
    pub known_size: u64,
    /// Number of items whose size is not known yet: IO items whose request has not completed
    /// successfully yet. They do not contribute to `known_size`.
    pub unknown_size_count: u64,
    /// Summed logical size of the items, saturating at u64::MAX. The logical size of an item is set
    /// by the function that produced it, IO items do not have one (0).
    pub logical_size: u64,
}

impl SetMetadata {
    /// Size of the encoded metadata in bytes.
    pub const ENCODED_LEN: usize = 4 * size_of::<u64>();

    /// Collects the metadata of a set
    pub fn of_set(set: &DataSet) -> Self {
        let mut metadata = SetMetadata {
            item_count: set.len() as u64,
            ..Default::default()
        };
        for item in set.items.iter() {
            match known_size(item) {
                Some(size) => metadata.known_size += size as u64,
                None => metadata.unknown_size_count += 1,
            }
            metadata.logical_size = metadata.logical_size.saturating_add(item.logical_size);
        }
        metadata
    }

    /// Encodes the fields as consecutive little endian u64 in declaration order
    pub fn to_le_bytes(&self) -> [u8; Self::ENCODED_LEN] {
        let fields = [
            self.item_count,
            self.known_size,
            self.unknown_size_count,
            self.logical_size,
        ];
        let mut bytes = [0u8; Self::ENCODED_LEN];
        for (chunk, field) in bytes.chunks_exact_mut(size_of::<u64>()).zip(fields) {
            chunk.copy_from_slice(&field.to_le_bytes());
        }
        bytes
    }
}

/// Builds the input metadata set for the given data inputs.
pub fn input_metadata_set(names: &[String], sets: &[DataSet]) -> DandelionResult<DataSet> {
    DataSet::from_keyed_bytes(
        names
            .iter()
            .zip(sets)
            .enumerate()
            .map(|(key, (name, set))| {
                let data = SetMetadata::of_set(set).to_le_bytes().to_vec();
                (name.clone(), key as u32, data)
            }),
    )
}

/// The size of the item if it is already known. For IO items it is only known once their request
/// has completed successfully, possibly for another consumer, as they share the resolution.
fn known_size(item: &DataItem) -> Option<usize> {
    match &item.data {
        ItemData::Io(io) => match io.resolved.get() {
            Some(Ok(contexts)) => contexts.get(io.set_index).map(|ctx| ctx.size()),
            _ => None,
        },
        _ => Some(item.size()),
    }
}

/// Builds the output metadata set for the given outputs.
pub fn output_metadata_set(names: &[String]) -> DandelionResult<DataSet> {
    DataSet::from_keyed_bytes(
        names
            .iter()
            .enumerate()
            .map(|(key, name)| (name.clone(), key as u32, vec![])),
    )
}

/// Reads the composition source from the output sets of a planner.
pub fn read_composition(planner_output: &[Arc<Vec<DataItem>>]) -> DandelionResult<String> {
    let item = match planner_output.first().map(|set| set.as_slice()) {
        Some([item]) => item,
        _ => {
            return err_dandelion!(DandelionError::FunctionRegistry(
                FunctionRegistryError::InvalidPlan(format!(
                    "Planner needs to return exactly one item in its '{}' set",
                    COMPOSITION_SET
                )),
            ))
        }
    };
    let local = item.local_ref()?;
    let mut bytes = vec![0u8; local.pos.size];
    local.ctx.read(local.pos.offset, &mut bytes)?;
    match String::from_utf8(bytes) {
        Ok(composition) => Ok(composition),
        Err(_) => err_dandelion!(DandelionError::FunctionRegistry(
            FunctionRegistryError::InvalidPlan(String::from(
                "Composition returned by the planner is not valid UTF-8"
            )),
        )),
    }
}

/// Splits the ident of an item in the '{PLAN_INPUTS_SET}' set into the decimal index of its
/// additional input set and its ident in that set, if it starts with an index.
fn split_plan_input_ident(ident: &str) -> Option<(&str, &str)> {
    ident
        .split_once(PLAN_INPUT_INDEX_SEPARATOR)
        .filter(|(index, _)| !index.is_empty() && index.bytes().all(|b| b.is_ascii_digit()))
}

/// Splits the items of the '{PLAN_INPUTS_SET}' output set of a planner into the
/// `num_additional_sets` additional input sets of the plan by the index in their ident.
pub fn additional_sets(
    planner_output: &[Arc<Vec<DataItem>>],
    num_additional_sets: usize,
) -> DandelionResult<Vec<DataSet>> {
    let mut sets = vec![Vec::new(); num_additional_sets];
    let items = planner_output.get(1).map_or(&[][..], |set| set.as_slice());
    for item in items {
        let split = split_plan_input_ident(&item.ident);
        let index = split.map_or("0", |(index, _)| index);
        // an index too large for usize is out of range as well
        let Some(set) = index.parse::<usize>().ok().and_then(|i| sets.get_mut(i)) else {
            return err_dandelion!(DandelionError::FunctionRegistry(
                FunctionRegistryError::InvalidPlan(format!(
                    "Item '{}' in the '{}' set of the planner is for additional input set {}, \
                     but the composition only takes {} additional input sets",
                    item.ident, PLAN_INPUTS_SET, index, num_additional_sets
                )),
            ));
        };
        set.push(match split {
            Some((_, ident)) => item.with_ident(ident.to_string()),
            None => item.clone(),
        });
    }
    Ok(sets
        .into_iter()
        .map(|items| DataSet::from_items(Arc::new(items)))
        .collect())
}

/// Parses the composition returned by the planner of a metafunction and checks that it takes
/// the data inputs of the application followed by any number of additional input sets and
/// produces the outputs of the application. Returns the number of additional input sets.
pub fn parse_plan<R: Registry>(
    registry: &R,
    function_id: &FunctionId,
    plan: &str,
    application: &MetaApplication,
) -> DandelionResult<(FunctionId, CompositionTemplate, usize)> {
    let invalid_plan = |reason: String| {
        err_dandelion!(DandelionError::FunctionRegistry(
            FunctionRegistryError::InvalidPlan(format!(
                "Composition returned by the planner of {} {}",
                function_id, reason
            )),
        ))
    };
    let mut templates = match CompositionTemplate::parse(plan, registry) {
        Ok(templates) => templates,
        Err(err) => return invalid_plan(format!("failed to parse: {}", err.error)),
    };
    let num_compositions = templates.len();
    let (plan_id, template, metadata) = match templates.pop() {
        Some(parsed) if num_compositions == 1 => parsed,
        _ => {
            return invalid_plan(format!(
                "has to contain exactly one composition, found {}",
                num_compositions
            ))
        }
    };
    if metadata.input_sets.len() < application.input_names.len()
        || metadata.output_sets.len() != application.output_names.len()
    {
        return invalid_plan(format!(
            "takes {} input sets and returns {} output sets instead of at least {} and {}",
            metadata.input_sets.len(),
            metadata.output_sets.len(),
            application.input_names.len(),
            application.output_names.len()
        ));
    }
    let num_additional_sets = metadata.input_sets.len() - application.input_names.len();
    Ok((plan_id, template, num_additional_sets))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::function_registry::FunctionRegistry;
    use dandelion_commons::SystemFunction;
    use memory::{
        context::{read_only::ReadOnlyContext, Context},
        IoData,
    };
    use tokio::sync::OnceCell;

    fn bytes_set(items: &[(&str, &[u8])]) -> DataSet {
        DataSet::from_bytes(
            items
                .iter()
                .map(|(name, data)| (name.to_string(), data.to_vec())),
        )
        .unwrap()
    }

    fn read_bytes(item: &DataItem) -> Vec<u8> {
        let local = item.local_ref().unwrap();
        let mut bytes = vec![0u8; local.pos.size];
        local.ctx.read(local.pos.offset, &mut bytes).unwrap();
        bytes
    }

    fn read_metadata(item: &DataItem) -> SetMetadata {
        let bytes = read_bytes(item);
        assert_eq!(bytes.len(), 32, "metadata item holds four u64");
        let field = |i: usize| u64::from_le_bytes(bytes[i * 8..(i + 1) * 8].try_into().unwrap());
        SetMetadata {
            item_count: field(0),
            known_size: field(1),
            unknown_size_count: field(2),
            logical_size: field(3),
        }
    }

    fn set_metadata(
        item_count: u64,
        known_size: u64,
        unknown_size_count: u64,
        logical_size: u64,
    ) -> SetMetadata {
        SetMetadata {
            item_count,
            known_size,
            unknown_size_count,
            logical_size,
        }
    }

    /// Asserts the result is an InvalidPlan error whose message contains `reason`, which tells the
    /// checks apart that all report InvalidPlan.
    fn assert_invalid_plan<T: std::fmt::Debug>(result: DandelionResult<T>, reason: &str) {
        match result {
            Err(err) => match &err.error {
                DandelionError::FunctionRegistry(FunctionRegistryError::InvalidPlan(msg)) => {
                    assert!(msg.contains(reason), "expected '{reason}' in '{msg}'")
                }
                other => panic!("expected InvalidPlan, got {:?}", other),
            },
            Ok(value) => panic!("expected InvalidPlan, got Ok({:?})", value),
        }
    }

    #[test]
    fn input_metadata_describes_each_input_in_application_order() {
        let names = vec![String::from("A"), String::from("B")];
        let sets = [
            bytes_set(&[("a0", b"abc"), ("a1", b"defgh")]),
            DataSet::default(),
        ];

        let metadata = input_metadata_set(&names, &sets).unwrap();

        let items: Vec<_> = metadata
            .items
            .iter()
            .map(|i| (i.ident.as_str(), i.key))
            .collect();
        assert_eq!(items, [("A", 0), ("B", 1)]);
        // 2 items -> len of 2
        // "abc" -> 3B, "defgh" -> 5B
        // 0 items of unknown size (i.e. no unresolved IoData)
        // no logical sizes set
        assert_eq!(read_metadata(&metadata.items[0]), set_metadata(2, 8, 0, 0));
        // empty DataSet
        assert_eq!(
            read_metadata(&metadata.items[1]),
            SetMetadata::default(),
            "empty input still described"
        );
    }

    #[test]
    fn input_metadata_sums_logical_sizes() {
        let names = vec![String::from("A"), String::from("B")];
        let a = bytes_set(&[("a0", b"abc"), ("a1", b"defgh")]);
        let b = bytes_set(&[("b0", b"x"), ("b1", b"y")]);
        let with_logical_sizes = |set: &DataSet, sizes: &[u64]| {
            DataSet::from_items(Arc::new(
                set.items
                    .iter()
                    .zip(sizes)
                    .map(|(item, size)| item.clone().with_logical_size(*size))
                    .collect(),
            ))
        };
        let sets = [
            with_logical_sizes(&a, &[3, 5]),
            with_logical_sizes(&b, &[u64::MAX, 1]),
        ];

        let metadata = input_metadata_set(&names, &sets).unwrap();

        assert_eq!(read_metadata(&metadata.items[0]), set_metadata(2, 8, 0, 8));
        assert_eq!(
            read_metadata(&metadata.items[1]),
            set_metadata(2, 2, 0, u64::MAX),
            "sum saturates instead of overflowing"
        );
    }

    fn io_item(
        request: &DataItem,
        resolved: Option<DandelionResult<Vec<Arc<Context>>>>,
        set_index: usize,
    ) -> DataItem {
        DataItem::new_io(
            request.ident.clone(),
            request.key,
            IoData {
                original_data: Box::new(request.data.clone()),
                resolved: Arc::new(OnceCell::new_with(resolved)),
                function: SystemFunction::HTTP,
                set_index,
            },
        )
    }

    fn context(bytes: &[u8]) -> Arc<Context> {
        Arc::new(ReadOnlyContext::from_boxed(bytes.to_vec().into_boxed_slice()).unwrap())
    }

    #[test]
    fn input_metadata_counts_only_unresolved_io_items_as_unknown_size() {
        let local = bytes_set(&[("local", b"abcd"), ("request", b"GET /something")]);
        let request = &local.items[1];
        // header and body output of the request, the item is the body (set index 1)
        let response = vec![context(b"HTTP/1.1 200 OK"), context(b"0123456789")];
        let failed = err_dandelion!(DandelionError::MemcachedError);
        let set = DataSet::from_items(Arc::new(vec![
            local.items[0].clone(),
            io_item(request, None, 0),
            io_item(request, Some(Ok(response)), 1),
            io_item(request, Some(failed), 0),
        ]));

        let metadata = input_metadata_set(&[String::from("A")], &[set]).unwrap();

        // 4 items
        // "abcd" -> 4B, resolved body "0123456789" -> 10B
        // the not yet resolved and the failed IO item are of unknown size
        // IO items have no logical size
        assert_eq!(read_metadata(&metadata.items[0]), set_metadata(4, 14, 2, 0));
    }

    #[test]
    fn output_metadata_has_one_empty_item_per_output_in_order() {
        let names = vec![String::from("X"), String::from("Y")];

        let metadata = output_metadata_set(&names).unwrap();

        let items: Vec<_> = metadata
            .items
            .iter()
            .map(|i| (i.ident.as_str(), i.key, i.size()))
            .collect();
        assert_eq!(items, [("X", 0, 0), ("Y", 1, 0)]);
    }

    #[test]
    fn read_composition_returns_the_planned_source() {
        let source = "composition Plan(A) => (B) { f(x = all A) => (B = y); }";
        let output = bytes_set(&[(COMPOSITION_SET, source.as_bytes())]);

        assert_eq!(read_composition(&[output.items]).unwrap(), source);
    }

    #[test]
    fn read_composition_requires_exactly_one_item() {
        let two_items = bytes_set(&[("first", b"a"), ("second", b"b")]);

        let reason = "exactly one item";
        assert_invalid_plan(read_composition(&[]), reason);
        assert_invalid_plan(read_composition(&[Arc::new(vec![])]), reason);
        assert_invalid_plan(read_composition(&[two_items.items]), reason);
    }

    #[test]
    fn read_composition_rejects_invalid_utf8() {
        let output = bytes_set(&[(COMPOSITION_SET, &[0xff, 0xfe])]);

        assert_invalid_plan(read_composition(&[output.items]), "not valid UTF-8");
    }

    const HTTP_DECLARATION: &str = "function HTTP (requests) => (headers, bodies);";

    /// Parses the plan for an application with the data inputs (A, B) and the output (Out).
    fn parse_test_plan(plan: &str) -> DandelionResult<(FunctionId, CompositionTemplate, usize)> {
        let application = MetaApplication {
            num_planner_inputs: 0,
            input_names: vec![String::from("A"), String::from("B")],
            output_names: vec![String::from("Out")],
        };
        let plan = format!("{HTTP_DECLARATION}\n{plan}");
        parse_plan(
            &FunctionRegistry::new(),
            &Arc::new(String::from("Plan")),
            &plan,
            &application,
        )
    }

    /// Planner output with an empty plan and the given (ident, key, data) items as plan inputs.
    fn planner_output(plan_inputs: &[(&str, u32, &[u8])]) -> Vec<Arc<Vec<DataItem>>> {
        let plan = bytes_set(&[(COMPOSITION_SET, b"")]);
        let plan_inputs = DataSet::from_keyed_bytes(
            plan_inputs
                .iter()
                .map(|(ident, key, data)| (ident.to_string(), *key, data.to_vec())),
        )
        .unwrap();
        vec![plan.items, plan_inputs.items]
    }

    /// (ident, key, data) of the items in the set.
    fn set_contents(set: &DataSet) -> Vec<(String, u32, Vec<u8>)> {
        set.items
            .iter()
            .map(|i| (i.ident.clone(), i.key, read_bytes(i)))
            .collect()
    }

    fn owned(items: &[(&str, u32, &[u8])]) -> Vec<(String, u32, Vec<u8>)> {
        items
            .iter()
            .map(|(ident, key, data)| (ident.to_string(), *key, data.to_vec()))
            .collect()
    }

    #[test]
    fn additional_sets_are_split_by_index_in_ident() {
        let output = planner_output(&[
            ("1:b0", 7, b"x"),
            ("0:a0", 3, b"abc"),
            ("1:b1", 2, b"yz"),
            ("0:a1", 3, b"de"),
        ]);

        let sets = additional_sets(&output, 2).unwrap();

        assert_eq!(sets.len(), 2);
        // index is stripped from the ident, items keep their key and order within a set
        assert_eq!(
            set_contents(&sets[0]),
            owned(&[("a0", 3, b"abc"), ("a1", 3, b"de")])
        );
        assert_eq!(
            set_contents(&sets[1]),
            owned(&[("b0", 7, b"x"), ("b1", 2, b"yz")])
        );
    }

    #[test]
    fn additional_sets_keep_logical_size() {
        let mut output = planner_output(&[("0:a0", 0, b"abc"), ("a1", 1, b"de")]);
        output[1] = Arc::new(
            output[1]
                .iter()
                .zip([3, 5])
                .map(|(item, size)| item.clone().with_logical_size(size))
                .collect(),
        );

        let sets = additional_sets(&output, 1).unwrap();

        // both the item whose ident is rewritten and the one passed on unchanged keep it
        let logical_sizes: Vec<_> = sets[0].items.iter().map(|i| i.logical_size).collect();
        assert_eq!(logical_sizes, [3, 5]);
    }

    #[test]
    fn additional_sets_strip_only_the_index() {
        let output = planner_output(&[("0:", 0, b"a"), ("00:x:y", 1, b"b")]);

        let sets = additional_sets(&output, 1).unwrap();

        // empty ident and ident containing the separator, leading zeros are allowed
        assert_eq!(
            set_contents(&sets[0]),
            owned(&[("", 0, b"a"), ("x:y", 1, b"b")])
        );
    }

    #[test]
    fn additional_sets_put_items_without_index_into_first_set() {
        let output = planner_output(&[
            ("plain", 5, b"a"),
            ("1:indexed", 0, b"b"),
            ("x1:not_an_index", 1, b"c"),
            (":empty_index", 2, b"d"),
        ]);

        let sets = additional_sets(&output, 2).unwrap();

        // idents without index are kept unchanged
        assert_eq!(
            set_contents(&sets[0]),
            owned(&[
                ("plain", 5, b"a"),
                ("x1:not_an_index", 1, b"c"),
                (":empty_index", 2, b"d")
            ])
        );
        assert_eq!(set_contents(&sets[1]), owned(&[("indexed", 0, b"b")]));
    }

    #[test]
    fn additional_sets_without_items_are_empty() {
        let output = planner_output(&[("2:c", 0, b"c")]);

        let sets = additional_sets(&output, 4).unwrap();

        let sizes: Vec<_> = sets.iter().map(|set| set.len()).collect();
        assert_eq!(sizes, [0, 0, 1, 0]);
    }

    #[test]
    fn additional_sets_are_empty_without_plan_inputs() {
        assert!(additional_sets(&planner_output(&[]), 0).unwrap().is_empty());
        // planner output without the plan inputs set
        let plan_only = &planner_output(&[])[..1];
        let sets = additional_sets(plan_only, 1).unwrap();
        assert_eq!(sets.len(), 1);
        assert!(sets[0].items.is_empty());
    }

    #[test]
    fn additional_sets_rejects_index_beyond_composition_inputs() {
        let reason = |index: &str| {
            format!("for additional input set {index}, but the composition only takes 1 additional")
        };
        let output = planner_output(&[("0:a", 0, b"a"), ("1:b", 0, b"b")]);
        assert_invalid_plan(additional_sets(&output, 1), &reason("1"));

        // does not fit into usize
        let huge = "99999999999999999999999999";
        let output = planner_output(&[(&format!("{huge}:a"), 0, b"a")]);
        assert_invalid_plan(additional_sets(&output, 1), &reason(huge));
    }

    #[test]
    fn additional_sets_rejects_item_without_index_without_additional_inputs() {
        let output = planner_output(&[("plain", 0, b"a")]);

        assert_invalid_plan(
            additional_sets(&output, 0),
            "for additional input set 0, but the composition only takes 0 additional",
        );
    }

    #[test]
    fn parse_plan_counts_inputs_after_data_inputs_as_additional() {
        let (_, _, num_additional_sets) = parse_test_plan(
            "composition Planned (A, B, Extra0, Extra1) => (Out) {
                HTTP (requests = all Extra1) => (Out = bodies);
            }",
        )
        .unwrap();

        assert_eq!(num_additional_sets, 2);
    }

    #[test]
    fn parse_plan_accepts_matching_composition() {
        let (plan_id, _, num_additional_sets) = parse_test_plan(
            "composition Planned (A, B) => (Out) {
                HTTP (requests = all A) => (Out = bodies);
            }",
        )
        .unwrap();

        assert_eq!(*plan_id, "Planned");
        assert_eq!(num_additional_sets, 0);
    }

    #[test]
    fn parse_plan_rejects_unparsable_source() {
        let reason = "failed to parse";
        // syntax error
        assert_invalid_plan(
            parse_test_plan("composition Planned (A, B) => (Out) {"),
            reason,
        );
        // function not known to the registry
        assert_invalid_plan(
            parse_test_plan(
                "function Unknown (x) => (y);
                composition Planned (A, B) => (Out) {
                    Unknown (x = all A) => (Out = y);
                }",
            ),
            reason,
        );
    }

    #[test]
    fn parse_plan_requires_exactly_one_composition() {
        let composition = |name: &str| {
            format!(
                "composition {name} (A, B) => (Out) {{
                    HTTP (requests = all A) => (Out = bodies);
                }}"
            )
        };

        // declarations only
        assert_invalid_plan(parse_test_plan(""), "exactly one composition, found 0");
        assert_invalid_plan(
            parse_test_plan(&format!(
                "{}\n{}",
                composition("First"),
                composition("Second")
            )),
            "exactly one composition, found 2",
        );
    }

    #[test]
    fn parse_plan_rejects_wrong_input_count() {
        assert_invalid_plan(
            parse_test_plan(
                "composition Planned (A) => (Out) {
                    HTTP (requests = all A) => (Out = bodies);
                }",
            ),
            "takes 1 input sets and returns 1 output sets instead of at least 2 and 1",
        );
    }

    #[test]
    fn parse_plan_rejects_wrong_output_count() {
        assert_invalid_plan(
            parse_test_plan(
                "composition Planned (A, B) => (Out, Headers) {
                    HTTP (requests = all A) => (Out = bodies, Headers = headers);
                }",
            ),
            "takes 2 input sets and returns 2 output sets instead of at least 2 and 1",
        );
    }
}
