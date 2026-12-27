//! A slot written as a corgi lambda, `pat -> body`, whose pattern does not fit its slot's rows, or
//! whose body does not parse, is refused at install with corgi's message. What lambdas compute is
//! checked against recorded answers, in `tests/programs` (`lambda_slots.ddp` and the rest).

use interactive::{lower, parse};

#[test]
fn aliases_inside_lambdas_explain_the_limit() {
    timely::execute_directly(|worker| {
        let src = r#"type Text = List(int); input 0 as rows : (int, Text); output "out" = rows | map((k, x : Text) -> (k, x));"#;
        let program = lower::lower_tree(parse::pipe::parse(src));
        let error = interactive::server::Server::new().install(worker, "p", &program).unwrap_err();
        assert!(error.contains("alias `Text`: aliases are not yet available inside lambdas"), "{error}");
    });
}

#[test]
fn inline_enums_inside_lambdas_still_work() {
    timely::execute_directly(|worker| {
        let src = r#"input 0 as rows : (int, int); output "out" = rows | map((k, v) -> enum Local = One int in (k, v inject One));"#;
        let program = lower::lower_tree(parse::pipe::parse(src));
        interactive::server::Server::new().install(worker, "p", &program).unwrap();
    });
}

#[test]
fn mismatched_lambdas_are_refused_at_install() {
    timely::execute_directly(|worker| {
        for (src, says) in [
            (r#"input 0 as rows : ((int, int), ()); output "a" = rows | map(((s), ()) -> ((s), ()));"#, "wants a product of 1 field"),
            (r#"input 0 as rows : ((int, int), ()); output "a" = rows | filter(((s, d), ()) -> (s, d));"#, "not an integer"),
            (r#"input 0 as rows : ((int, int), ()); output "a" = rows | map(((s, d), ()) -> (s, d, ) add);"#, "expected an expression"),
            // Type errors the optimizer would trip on, or drop as unused.
            (r#"input 0 as rows : (int, ()); output "a" = rows | map((k, v) -> ((k, v).2, ()));"#, "expected a product of more than 2 fields"),
            (r#"input 0 as rows : (int, ()); output "a" = rows | map((k, v) -> let (a, b, c) = (k, v) in (k, v));"#, "wants a product of 3 fields"),
        ] {
            let mut program = lower::lower_tree(parse::pipe::parse(src));
            interactive::passes::optimize(&mut program);
            let error = interactive::server::Server::new().install(worker, "p", &program).unwrap_err();
            assert!(error.contains(says), "{src}: {error}");
        }
    });
}
