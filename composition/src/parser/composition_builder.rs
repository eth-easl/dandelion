use std::{
    collections::{hash_map::Entry, HashMap, HashSet},
    sync::Arc,
};

use dandelion_commons::{dandelion_err, CompositionError, DandelionError, FunctionId};
use memory::data::Metadata;

use crate::{
    parser::{
        ErrorDiagnostic, FunctionDecl, Registry, SpannedCompositionDecl,
        SpannedFunctionApplication, SpannedFunctionDecl, Statement,
    },
    sharding::{JoinStrategy, Sharding},
    CompositionTemplate, FunctionTemplate, InputSetTemplate,
};

macro_rules! composition_err {
    ($span:expr, $variant:ident, $($arg:tt)*) => {
        ErrorDiagnostic::new(
            $span.clone(),
            dandelion_err!(DandelionError::Composition(
                CompositionError::$variant(format!($($arg)*))
            )),
        )
    };
}

macro_rules! ret_composition_err {
    ($($arg:tt)*) => {
        return Err(composition_err!($($arg)*))
    };
}

/// Builds the compositions from the parser outputs validating them and building the correct join
/// orders required by the JoinIterators (that compute the shardings) in the process.
pub(super) struct CompositionBuilder<'src, R: Registry> {
    registry: &'src R,
    declared_functions: HashMap<&'src str, &'src FunctionDecl<'src>>,
    composition_ids: HashSet<&'src str>,
    compositions: Vec<(FunctionId, CompositionTemplate, Metadata)>,
}

impl<'src, R: Registry> CompositionBuilder<'src, R> {
    pub(super) fn new(registry: &'src R) -> Self {
        CompositionBuilder {
            registry,
            declared_functions: HashMap::new(),
            composition_ids: HashSet::new(),
            compositions: Vec::new(),
        }
    }

    pub(super) fn add_declaration(
        &mut self,
        decl: &'src SpannedFunctionDecl<'src>,
    ) -> Result<(), ErrorDiagnostic> {
        self.registry
            .check_declaration(decl.v.name, &decl.v.params, &decl.v.returns)
            .map_err(|err| ErrorDiagnostic::new(decl.span.clone(), err))?;
        self.declared_functions.insert(decl.v.name, &decl.v);
        Ok(())
    }

    /// Checks that reduce shardings are only used in reductions and that reductions are well-formed.
    fn check_reduction(
        fappl: &SpannedFunctionApplication,
        fdecl: &FunctionDecl,
    ) -> Result<(), ErrorDiagnostic> {
        let mut reduce_sharding = None;
        let mut feedback_outputs = HashSet::new();
        for arg in fappl.v.args.iter() {
            let name = arg.v.name;
            let is_reduce_input =
                matches!(arg.v.sharding, Sharding::ReduceAll | Sharding::ReduceKeyed);
            if !is_reduce_input {
                if arg.v.feedback.is_some() {
                    ret_composition_err!(
                        arg.span,
                        InvalidReduction,
                        "Argument {} has a feedback output but no reduce sharding.",
                        name
                    );
                }
                if fappl.v.is_reduction && arg.v.sharding != Sharding::All {
                    ret_composition_err!(
                        arg.span,
                        InvalidReduction,
                        "Argument {} of a reduction must use an all or a reduce sharding.",
                        name
                    );
                }
                continue;
            }

            if !fappl.v.is_reduction {
                ret_composition_err!(
                    arg.span,
                    InvalidReduction,
                    "Argument {} uses a reduce sharding but {} is not applied with reduce.",
                    name,
                    fappl.v.name
                );
            }
            match reduce_sharding {
                Some(sharding) if sharding != arg.v.sharding => {
                    ret_composition_err!(
                        arg.span,
                        InvalidReduction,
                        "Mixing reduceAll and reduceKeyed inputs."
                    )
                }
                Some(Sharding::ReduceKeyed) => {
                    ret_composition_err!(
                        arg.span,
                        InvalidReduction,
                        "A reduction can have at most one reduceKeyed input."
                    )
                }
                _ => reduce_sharding = Some(arg.v.sharding),
            }
            let Some(feedback) = arg.v.feedback else {
                ret_composition_err!(
                    arg.span,
                    InvalidReduction,
                    "Argument {} does not specify which output is fed back into it.",
                    name
                );
            };
            if !fdecl.returns.contains(&feedback) {
                ret_composition_err!(
                    arg.span,
                    InvalidReduction,
                    "Feedback output {} is not a declared return of function {}.",
                    feedback,
                    fappl.v.name
                );
            }
            if !feedback_outputs.insert(feedback) {
                ret_composition_err!(
                    arg.span,
                    InvalidReduction,
                    "Output {} is fed back into more than one argument.",
                    feedback
                );
            }
        }

        if !fappl.v.is_reduction {
            return Ok(());
        }
        if reduce_sharding.is_none() {
            ret_composition_err!(
                fappl.span,
                InvalidReduction,
                "Reduction {} has no reduceAll or reduceKeyed input.",
                fappl.v.name
            );
        }
        if fappl.v.join_strategy.is_some() {
            ret_composition_err!(
                fappl.span,
                InvalidReduction,
                "Reduction {} cannot have a join strategy.",
                fappl.v.name
            );
        }
        for ret in fappl.v.rets.iter() {
            if fdecl.returns.contains(&ret.v.name) && !feedback_outputs.contains(ret.v.name) {
                ret_composition_err!(
                    ret.span,
                    InvalidReduction,
                    "Output {} of a reduction is used but not fed back into any input.",
                    ret.v.name
                );
            }
        }
        Ok(())
    }

    fn process_function_application(
        &mut self,
        fappl: &SpannedFunctionApplication,
        data_set_ids: &mut HashMap<&str, usize>,
    ) -> Result<FunctionTemplate, ErrorDiagnostic> {
        let fdecl = &self.declared_functions.get(&fappl.v.name).ok_or_else(|| {
            composition_err!(
                fappl.span,
                UnknownFunction,
                "Unknown function '{}'.",
                fappl.v.name
            )
        })?;
        if fdecl.params.len() < fappl.v.args.len() || fdecl.returns.len() < fappl.v.rets.len() {
            ret_composition_err!(
                fappl.span,
                InvalidFunctionApplication,
                "Function declaration and application mismatch for function {}.",
                fappl.v.name
            );
        }
        Self::check_reduction(fappl, fdecl)?;
        let num_params = fdecl.params.len();

        // find the indices of the sets in the function application by looking though the definition
        let mut input_templates = vec![None; num_params];
        // spans of the arguments that filled each parameter slot, kept around to point join
        // related errors at the argument rather than the whole application
        let mut arg_spans = vec![None; num_params];
        for arg in fappl.v.args.iter() {
            if let Some(arg_set_idx) = fdecl
                .params
                .iter()
                .position(|param_name| arg.v.name == *param_name)
            {
                let mut seen_set_ids = HashSet::new();
                let data_set_ids_arg = arg
                    .v
                    .idents
                    .iter()
                    .map(|ident| {
                        let set_id = *data_set_ids.get(ident).ok_or_else(|| {
                            composition_err!(
                                arg.span,
                                UndefinedDataSet,
                                "Could not find data set {} used as input for argument {} in function {}.",
                                ident,
                                arg.v.name,
                                fappl.v.name
                            )
                        })?;
                        if !seen_set_ids.insert(set_id) {
                            ret_composition_err!(
                                arg.span,
                                InvalidFunctionApplication,
                                "Data set {} is used more than once as source for argument {} in function {}.",
                                ident,
                                arg.v.name,
                                fappl.v.name
                            );
                        }
                        Ok(set_id)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                arg_spans[arg_set_idx] = Some(arg.span.clone());
                input_templates[arg_set_idx] = Some(InputSetTemplate {
                    set_idcs: data_set_ids_arg,
                    sharding: arg.v.sharding,
                    optional: arg.v.optional,
                    feedback: arg.v.feedback.and_then(|feedback| {
                        fdecl
                            .returns
                            .iter()
                            .position(|return_name| feedback == *return_name)
                    }),
                });
            } else {
                ret_composition_err!(
                    arg.span,
                    InvalidFunctionApplication,
                    "Argument {} does not match any of the declared arguments for function {}.",
                    arg.v.name,
                    fappl.v.name
                );
            }
        }

        // find the join order
        let mut processed_sets = vec![false; num_params];
        let mut join_order = Vec::new();
        let mut any_join_order = Vec::new();
        if let Some(strategy) = fappl
            .v
            .join_strategy
            .as_ref()
            .filter(|&s| !(s.join_strategy_order.is_empty() || s.join_strategies.is_empty()))
        {
            debug_assert!(strategy.join_strategy_order.len() - 1 == strategy.join_strategies.len());
            let mut curr_join_chain_any = None;
            let mut curr_strategy = JoinStrategy::Cross;
            for (i, arg_name) in strategy.join_strategy_order.iter().enumerate() {
                // find argument set index
                let arg_set_idx = fdecl
                    .params
                    .iter()
                    .position(|param_name| *param_name == *arg_name)
                    .ok_or_else(|| {
                        composition_err!(
                            fappl.span,
                            InvalidFunctionApplication,
                            "Join order for {} contains unknown argument name {}.",
                            fappl.v.name,
                            arg_name
                        )
                    })?;
                // best span available for this argument slot, falling back to the whole
                // application when the join clause references an argument that was not passed
                let arg_span = || {
                    arg_spans[arg_set_idx]
                        .clone()
                        .unwrap_or_else(|| fappl.span.clone())
                };

                // check that this set has not already been processed
                if processed_sets[arg_set_idx] {
                    ret_composition_err!(
                        arg_span(),
                        InvalidSecondJoin,
                        "Joining argument '{}' twice.",
                        arg_name
                    );
                }
                processed_sets[arg_set_idx] = true;

                // get strategy
                if i > 0 {
                    curr_strategy = strategy.join_strategies[i - 1];
                    if curr_strategy == JoinStrategy::Cross {
                        curr_join_chain_any = None;
                    }
                }
                if let Some(ref mut input) = input_templates[arg_set_idx] {
                    match input.sharding {
                        Sharding::Keyed(ref mut strategy) => {
                            if let Some(is_any) = curr_join_chain_any {
                                if is_any {
                                    ret_composition_err!(
                                        arg_span(),
                                        InvalidJoinSharding,
                                        "Mixing keyed and anyKeyed shardings: Encountered keyed while processing any chain for index {}.",
                                        arg_set_idx
                                    );
                                }
                            }
                            curr_join_chain_any = Some(false);
                            join_order.push(arg_set_idx);
                            if i > 0 {
                                *strategy = curr_strategy;
                            }
                        }
                        Sharding::AnyKeyed(ref mut strategy) => {
                            if let Some(is_any) = curr_join_chain_any {
                                if !is_any {
                                    ret_composition_err!(
                                        arg_span(),
                                        InvalidJoinSharding,
                                        "Mixing keyed and anyKeyed shardings: Encountered anyKeyed while processing non-any chain for index {}.",
                                        arg_set_idx
                                    );
                                }
                            }
                            curr_join_chain_any = Some(true);
                            any_join_order.push(arg_set_idx);
                            if i > 0 {
                                *strategy = curr_strategy;
                            }
                        }
                        _ => ret_composition_err!(
                            arg_span(),
                            InvalidJoinSharding,
                            "Joining set with non-keyed sharding (set_index: {}, sharding: {:?}.",
                            arg_set_idx,
                            input.sharding
                        ),
                    }
                }
            }
        }
        // add remaining sets with keyed shardings that have no specific join order
        for (set_idx, set_id_opt) in input_templates.iter().enumerate() {
            if processed_sets[set_idx] {
                continue;
            }
            if let Some(set_id) = set_id_opt {
                if matches!(set_id.sharding, Sharding::Keyed(_) | Sharding::ReduceKeyed) {
                    processed_sets[set_idx] = true;
                    join_order.push(set_idx);
                }
            }
        }
        // add joined any sets
        join_order.extend(any_join_order);
        // fill up the remaining join order/strategy
        for (set_idx, is_processed) in processed_sets.iter().enumerate() {
            if !is_processed {
                join_order.push(set_idx);
            }
        }

        // find the index in the original definition for each return set in the application
        let mut outputs = vec![None; fdecl.returns.len()];
        for ret in fappl.v.rets.iter() {
            if let Some(ret_set_idx) = fdecl
                .returns
                .iter()
                .position(|return_name| ret.v.name == *return_name)
            {
                let data_set_id = data_set_ids.get(&ret.v.ident).ok_or_else(|| {
                    composition_err!(
                        ret.span,
                        UndefinedDataSet,
                        "Could not find data set {} used as output for return {} in function {}.",
                        ret.v.ident,
                        ret.v.name,
                        fappl.v.name
                    )
                })?;
                outputs[ret_set_idx] = Some(*data_set_id);
            } else {
                ret_composition_err!(
                    ret.span,
                    InvalidFunctionApplication,
                    "Return {} does not match any of the declared returns for function {}.",
                    ret.v.name,
                    fappl.v.name
                );
            }
        }
        Ok(FunctionTemplate {
            id: Arc::new(fdecl.name.to_string()),
            params: input_templates,
            join_order: Arc::new(join_order),
            returns: outputs,
        })
    }

    pub(super) fn add_composition(
        &mut self,
        comp: &'src SpannedCompositionDecl<'src>,
    ) -> Result<(), ErrorDiagnostic> {
        // check if composition name is already taken
        if self.registry.id_exists(comp.v.name) || self.composition_ids.contains(&comp.v.name) {
            ret_composition_err!(
                comp.span,
                DuplicateIdentifier,
                "Composition identifier '{}' is already taken.",
                comp.v.name
            );
        }
        self.composition_ids.insert(comp.v.name);

        // add composition input sets
        let mut data_set_counter = 0usize;
        let mut data_set_ids = HashMap::new();
        for input_set_name in comp.v.params.iter() {
            if data_set_ids
                .insert(*input_set_name, data_set_counter)
                .is_some()
            {
                ret_composition_err!(
                    comp.span,
                    DuplicateSetName,
                    "Duplicate set name '{}'.",
                    input_set_name
                );
            }
            data_set_counter += 1;
        }
        let inputs_end_idx = data_set_counter;

        // add composition output sets
        let mut output_map = HashMap::new();
        let output_sets_start = data_set_counter;
        for (output_index, output_set_name) in comp.v.returns.iter().enumerate() {
            match data_set_ids.entry(output_set_name) {
                Entry::Vacant(v) => {
                    v.insert(data_set_counter);
                    output_map.insert(data_set_counter, output_index);
                    data_set_counter += 1;
                }
                // output set is input set
                Entry::Occupied(occupied) => {
                    output_map.insert(*occupied.get(), output_index);
                }
            };
        }
        let output_end_idx = data_set_counter;

        // add all return sets from functions
        for statement in comp.v.statements.iter() {
            match statement {
                Statement::FunctionApplication(spanned_fa) => {
                    for ret in spanned_fa.v.rets.iter() {
                        match data_set_ids.entry(ret.v.ident) {
                            Entry::Vacant(v) => {
                                v.insert(data_set_counter);
                                data_set_counter += 1;
                            }
                            Entry::Occupied(o) => {
                                if output_sets_start <= *o.get() && *o.get() < output_end_idx {
                                    continue;
                                } else {
                                    ret_composition_err!(
                                        ret.span,
                                        DuplicateSetName,
                                        "Duplicate set name '{}'.",
                                        ret.v.ident
                                    );
                                }
                            }
                        }
                    }
                }
                Statement::Loop(_) => {
                    todo!("loop semantics need to be fleshed out and compositions extended to acomodate them");
                }
            }
        }

        // have enumerated all set that are available so can start putting the composition together
        let functions: Vec<_> = comp
            .v
            .statements
            .iter()
            .map(|statement| match statement {
                Statement::FunctionApplication(fappl) => {
                    self.process_function_application(fappl, &mut data_set_ids)
                }
                Statement::Loop(_) => {
                    todo!("Need to implement loop support in compositions")
                }
            })
            .collect::<Result<_, _>>()?;

        Self::check_acyclic(
            comp.v.name,
            &functions,
            &comp.v.statements,
            data_set_counter,
        )?;

        let metadata = Metadata {
            input_sets: comp
                .v
                .params
                .iter()
                .map(|name| (name.to_string(), None))
                .collect(),
            output_sets: comp.v.returns.iter().map(|name| name.to_string()).collect(),
            min_set_bytes: vec![],
        };
        self.compositions.push((
            Arc::new(comp.v.name.to_string()),
            CompositionTemplate {
                functions,
                params: (0..inputs_end_idx).collect(),
                returns: (inputs_end_idx..output_end_idx).collect(),
                num_sets: data_set_counter,
            },
            metadata,
        ));

        Ok(())
    }

    /// Checks that no function of a composition (transitively) consumes one of its own outputs,
    /// using a depth-first search over the functions in O(functions + edges).
    fn check_acyclic(
        composition_name: &str,
        functions: &[FunctionTemplate],
        function_spans: &[Statement],
        num_sets: usize,
    ) -> Result<(), ErrorDiagnostic> {
        #[derive(Clone, Copy, PartialEq)]
        enum Visit {
            Unvisited,
            OnPath,
            Done,
        }

        let mut set_consumers = vec![vec![]; num_sets];
        for (f_idx, f) in functions.iter().enumerate() {
            for in_templ in f.params.iter().flatten() {
                for set_idx in in_templ.set_idcs.iter() {
                    set_consumers[*set_idx].push(f_idx);
                }
            }
        }
        // a function's successors are all functions consuming one of its return sets
        let successors: Vec<Vec<usize>> = functions
            .iter()
            .map(|f| {
                f.returns
                    .iter()
                    .flatten()
                    .flat_map(|set_idx| set_consumers[*set_idx].iter().copied())
                    .collect()
            })
            .collect();

        let mut visits = vec![Visit::Unvisited; functions.len()];
        for root in 0..functions.len() {
            if visits[root] != Visit::Unvisited {
                continue;
            }
            // the current path holds each function with the index of the next successor to visit
            visits[root] = Visit::OnPath;
            let mut path = vec![(root, 0)];
            while let Some(&(f_idx, next)) = path.last() {
                let Some(&succ) = successors[f_idx].get(next) else {
                    visits[f_idx] = Visit::Done;
                    path.pop();
                    continue;
                };
                path.last_mut().expect("path is not empty").1 += 1;
                match visits[succ] {
                    Visit::Unvisited => {
                        visits[succ] = Visit::OnPath;
                        path.push((succ, 0));
                    }
                    Visit::OnPath => {
                        let cycle_start = path
                            .iter()
                            .position(|(f, _)| *f == succ)
                            .expect("functions on the path are part of it");
                        let cycle: Vec<_> = path[cycle_start..]
                            .iter()
                            .map(|(f, _)| functions[*f].id.as_str())
                            .chain(std::iter::once(functions[succ].id.as_str()))
                            .collect();
                        let span = match &function_spans[succ] {
                            Statement::FunctionApplication(fappl) => fappl.span.clone(),
                            Statement::Loop(_) => {
                                todo!("Need to implement loop support in compositions")
                            }
                        };
                        ret_composition_err!(
                            span,
                            CyclicComposition,
                            "Composition '{}' contains a cycle: {}.",
                            composition_name,
                            cycle.join(" -> ")
                        );
                    }
                    Visit::Done => {}
                }
            }
        }
        Ok(())
    }

    pub(super) fn collect(self) -> Vec<(FunctionId, CompositionTemplate, Metadata)> {
        self.compositions
    }
}
