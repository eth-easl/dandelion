use crate::common::TestRegistry;
use composition::CompositionTemplate;
use dandelion_commons::DandelionError;

/// Asserts that `src` fails to parse/build with an error message containing `expected_substring`.
/// (`CompositionTemplate` isn't `Debug`, so this can't just go through `Result::expect_err`.)
fn expect_parse_error(src: &str, registry: &TestRegistry, expected_substring: &str) {
    let Err(err) = CompositionTemplate::parse(src, registry) else {
        panic!("expected a parse error");
    };
    let DandelionError::Parsing(msg) = &err.error else {
        panic!("expected a Parsing error, got {:?}", err.error);
    };
    assert!(
        msg.contains(expected_substring),
        "error message did not contain {expected_substring:?}:\n{msg}"
    );
    assert!(
        !msg.contains('\x1b'),
        "error message contains ANSI escape codes:\n{msg}"
    );
}

#[test]
fn calling_an_undeclared_function_is_rejected() {
    let src = r#"
        function Foo(A) => (B);
        composition Test(X) => (Y) {
            Bar(A = all X) => (Y = B);
        }
    "#;
    let registry = TestRegistry::new().with_function("Foo", &["A"], &["B"]);
    expect_parse_error(src, &registry, "Unknown function 'Bar'");
}

#[test]
fn declaration_mismatched_with_the_registry_is_rejected() {
    let src = r#"
        function Foo(A) => (B);
    "#;
    // The registry knows a `Foo` with a different signature than the one declared above.
    let registry = TestRegistry::new().with_function("Foo", &["Other"], &["B"]);
    expect_parse_error(
        src,
        &registry,
        "registered signature for 'Foo' does not match its declaration",
    );
    // The report header carries the registry error without its origin, the span label only its
    // inner message.
    let Err(err) = CompositionTemplate::parse(src, &registry) else {
        panic!("expected a parse error");
    };
    let DandelionError::Parsing(msg) = &err.error else {
        panic!("expected a Parsing error, got {:?}", err.error);
    };
    let mut lines = msg.lines();
    let header = lines.next().expect("diagnostic has a header");
    assert!(
        header.contains("Parsing("),
        "header does not contain the error:\n{msg}"
    );
    assert!(
        !header.contains(".rs:"),
        "header contains the error origin:\n{msg}"
    );
    assert!(
        lines.any(|line| {
            line.ends_with("registered signature for 'Foo' does not match its declaration")
                && !line.contains("Parsing(")
        }),
        "no span label with only the inner message:\n{msg}"
    );
}

#[test]
fn duplicate_composition_identifier_is_rejected() {
    let src = r#"
        composition Test(X) => (X) {}
        composition Test(X) => (X) {}
    "#;
    let registry = TestRegistry::new();
    expect_parse_error(src, &registry, "already taken");
}

#[test]
fn joining_the_same_argument_twice_is_rejected() {
    let src = r#"
        function FunA(A, B) => (C);
        composition Test(InputA, InputB) => (OutputC) {
            FunA(
                A = keyed InputA,
                B = keyed InputB
            ) => (OutputC = C)
            by A cross A;
        }
    "#;
    let registry = TestRegistry::new().with_function("FunA", &["A", "B"], &["C"]);
    expect_parse_error(src, &registry, "twice");
}

#[test]
fn unknown_argument_name_is_rejected() {
    let src = r#"
        function FunA(A, B) => (C);
        composition Test(InputA, InputB) => (OutputC) {
            FunA(Z = all InputA, B = all InputB) => (OutputC = C);
        }
    "#;
    let registry = TestRegistry::new().with_function("FunA", &["A", "B"], &["C"]);
    expect_parse_error(
        src,
        &registry,
        "does not match any of the declared arguments",
    );
}

#[test]
fn undefined_data_set_is_rejected() {
    let src = r#"
        function FunA(A, B) => (C);
        composition Test(InputA, InputB) => (OutputC) {
            FunA(A = all Ghost, B = all InputB) => (OutputC = C);
        }
    "#;
    let registry = TestRegistry::new().with_function("FunA", &["A", "B"], &["C"]);
    expect_parse_error(src, &registry, "Could not find data set Ghost");
}

#[test]
fn mixing_keyed_and_any_keyed_in_a_join_is_rejected() {
    let src = r#"
        function FunA(A, B) => (C);
        composition Test(InputA, InputB) => (OutputC) {
            FunA(
                A = keyed InputA,
                B = anyKeyed InputB
            ) => (OutputC = C)
            by A inner B;
        }
    "#;
    let registry = TestRegistry::new().with_function("FunA", &["A", "B"], &["C"]);
    expect_parse_error(src, &registry, "Mixing keyed and anyKeyed shardings");
}

#[test]
fn joining_a_non_keyed_sharding_is_rejected() {
    let src = r#"
        function FunA(A, B) => (C);
        composition Test(InputA, InputB) => (OutputC) {
            FunA(
                A = all InputA,
                B = all InputB
            ) => (OutputC = C)
            by A cross B;
        }
    "#;
    let registry = TestRegistry::new().with_function("FunA", &["A", "B"], &["C"]);
    expect_parse_error(src, &registry, "Joining set with non-keyed sharding");
}

#[test]
fn function_consuming_its_own_output_is_rejected() {
    let src = r#"
        function Emit(X) => (Y);
        composition Test(In) => (Out) {
            Emit(X = each Loop) => (Loop = Y);
        }
    "#;
    let registry = TestRegistry::new().with_function("Emit", &["X"], &["Y"]);
    expect_parse_error(
        src,
        &registry,
        "Composition 'Test' contains a cycle: Emit -> Emit",
    );
}

#[test]
fn cycle_across_multiple_functions_is_rejected() {
    let src = r#"
        function Start(X) => (Y);
        function Middle(X, Z) => (Y);
        function End(X) => (Y);
        composition Test(In) => (Out) {
            Start(X = all In) => (A = Y);
            Middle(X = each A, Z = each C) => (B = Y);
            End(X = each B) => (C = Y);
        }
    "#;
    let registry = TestRegistry::new()
        .with_function("Start", &["X"], &["Y"])
        .with_function("Middle", &["X", "Z"], &["Y"])
        .with_function("End", &["X"], &["Y"]);
    expect_parse_error(src, &registry, "contains a cycle: Middle -> End -> Middle");
}

#[test]
fn cycle_through_a_composition_output_set_is_rejected() {
    let src = r#"
        function Emit(X) => (Y);
        composition Test(In) => (Out) {
            Emit(X = all In) => (Out = Y);
            Emit(X = each Out) => (Out = Y);
        }
    "#;
    let registry = TestRegistry::new().with_function("Emit", &["X"], &["Y"]);
    expect_parse_error(src, &registry, "contains a cycle");
}

#[test]
fn duplicate_set_in_multiset_input_is_rejected() {
    let src = r#"
        function Foo(A) => (B);
        composition Test(X) => (Y) {
            Foo(A = all {X, X}) => (Y = B);
        }
    "#;
    let registry = TestRegistry::new().with_function("Foo", &["A"], &["B"]);
    expect_parse_error(src, &registry, "used more than once");
}

#[test]
fn undefined_set_in_multiset_input_is_rejected() {
    let src = r#"
        function Foo(A) => (B);
        composition Test(X) => (Y) {
            Foo(A = all {X, Z}) => (Y = B);
        }
    "#;
    let registry = TestRegistry::new().with_function("Foo", &["A"], &["B"]);
    expect_parse_error(src, &registry, "Could not find data set Z");
}

/// Asserts that the given application of a reduction function is rejected.
fn expect_reduction_error(application: &str, expected_substring: &str) {
    let src = format!(
        r#"
        function Combine(Cfg, A, B) => (OutA, OutB);
        composition Test(Config, X, Y) => (R, S) {{
            {application}
        }}
    "#
    );
    let registry =
        TestRegistry::new().with_function("Combine", &["Cfg", "A", "B"], &["OutA", "OutB"]);
    expect_parse_error(&src, &registry, expected_substring);
}

#[test]
fn reduce_sharding_without_reduce_keyword_is_rejected() {
    expect_reduction_error(
        "Combine(A = reduceAll X<OutA) => (R = OutA);",
        "Combine is not applied with reduce",
    );
}

#[test]
fn feedback_on_non_reduce_sharding_is_rejected() {
    expect_reduction_error(
        "Combine(A = all X<OutA) => (R = OutA);",
        "Argument A has a feedback output but no reduce sharding",
    );
}

#[test]
fn reduction_without_reduce_input_is_rejected() {
    expect_reduction_error(
        "reduce Combine(A = all X) => (R = OutA);",
        "has no reduceAll or reduceKeyed input",
    );
}

#[test]
fn reduction_with_other_parallel_input_is_rejected() {
    expect_reduction_error(
        "reduce Combine(A = reduceAll X<OutA, B = each Y) => (R = OutA);",
        "Argument B of a reduction must use an all or a reduce sharding",
    );
}

#[test]
fn mixing_reduce_all_and_reduce_keyed_is_rejected() {
    expect_reduction_error(
        "reduce Combine(A = reduceAll X<OutA, B = reduceKeyed Y<OutB) => (R = OutA);",
        "Mixing reduceAll and reduceKeyed inputs",
    );
}

#[test]
fn multiple_reduce_keyed_inputs_are_rejected() {
    expect_reduction_error(
        "reduce Combine(A = reduceKeyed X<OutA, B = reduceKeyed Y<OutB) => (R = OutA);",
        "at most one reduceKeyed input",
    );
}

#[test]
fn reduction_with_join_strategy_is_rejected() {
    expect_reduction_error(
        "reduce Combine(A = reduceAll X<OutA, B = all Y) => (R = OutA) by A inner B;",
        "cannot have a join strategy",
    );
}

#[test]
fn reduce_input_without_feedback_is_rejected() {
    expect_reduction_error(
        "reduce Combine(A = reduceAll X) => (R = OutA);",
        "Argument A does not specify which output is fed back into it",
    );
}

#[test]
fn unknown_feedback_output_is_rejected() {
    expect_reduction_error(
        "reduce Combine(A = reduceAll X<Other) => (R = OutA);",
        "Feedback output Other is not a declared return",
    );
}

#[test]
fn feeding_one_output_into_two_inputs_is_rejected() {
    expect_reduction_error(
        "reduce Combine(A = reduceAll X<OutA, B = reduceAll Y<OutA) => (R = OutA);",
        "Output OutA is fed back into more than one argument",
    );
}

#[test]
fn used_output_that_is_not_fed_back_is_rejected() {
    expect_reduction_error(
        "reduce Combine(A = reduceAll X<OutA) => (R = OutA, S = OutB);",
        "Output OutB of a reduction is used but not fed back",
    );
}
