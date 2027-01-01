//! Exercise the session parser, call checks, install and rendered timestamps together.
use std::io::Write;
use std::process::{Command, Stdio};

fn session(commands: &str, passes: &str) -> String {
    let mut server = Command::new(env!("CARGO_BIN_EXE_ddir_server"))
        .env("DDIR_PASSES", passes)
        .env("DDIR_BIND", "127.0.0.1:0")
        .env("DDIR_WS_BIND", "127.0.0.1:0")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(server.stdin.take().unwrap(), "{commands}bye exit").unwrap();
    let output = server.wait_with_output().unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn call_contracts_use_the_ambient_width() {
    let mut commands = String::new();
    for (id, width, signature, nested) in [
        ("r00", 0, "", false),
        ("r01", 0, "int", false),
        ("n1", 0, "int", true),
        ("r11", 1, "int", false),
        ("r12", 1, "int,int", false),
        ("r21", 2, "int", false),
        ("r22", 2, "int,int", false),
        ("n2", 2, "int,int", true),
        ("n3", 2, "int,int,int", true),
    ] {
        let a = if nested { "::a" } else { "a" };
        let call = format!("let f = call id {{ x = {a} | lift }}; let result = f::result;");
        let body = if nested {
            format!("let r = region {{ let l = loop {{ {call} }}; }}; output out = r::l::result;")
        } else {
            format!("{call} output out = result;")
        };
        for command in ["plan", "load"] {
            let req = format!("{command}{id}");
            commands.push_str(&format!(
                "{req} {command} {id} width={width} begin\n\
                 func id<K> {{ input x : (K, (int, ({signature}))); output result = x; }}\n\
                 feed 0 as a : (int,int);\n{body}\n{req} end-{command}\n"
            ));
        }
    }
    for id in ["r00", "n1"] {
        commands.push_str(&format!(
            "w feed {id} 0 9 val=8 time=()\ns seal {id} 0 []\nq{id} peek {id}::out\n"
        ));
    }
    for id in ["r22", "n3"] {
        commands.push_str(&format!(
            "w feed {id} 0 9 val=8 time=[2,3]\ns seal {id} 0 []\nq{id} peek {id}::out as-of [2,3]\n"
        ));
    }
    let out = session(&commands, "all");
    for id in ["r00", "n1", "r11", "r22", "n3"] {
        assert!(out.contains(&format!("plan{id} ok planned \"{id}\" (4 stages)")), "{out}");
        assert!(out.contains(&format!("load{id} ok installed")), "{out}");
    }
    for id in ["r01", "r12", "r21", "n2"] {
        for command in ["plan", "load"] {
            assert!(out.contains(&format!("{command}{id} err call `")), "{out}");
        }
    }
    assert!(out.contains("qr00 data 9 val=tuple(8,tuple())\n"), "{out}");
    assert!(out.contains("qn1 data 9 val=tuple(8,tuple(0))\n"), "{out}");
    assert!(out.contains("qr22 data 9 val=tuple(8,tuple(2,3))\n"), "{out}");
    assert!(out.contains("qn3 data 9 val=tuple(8,tuple(2,3,0))\n"), "{out}");
}

#[test]
fn plan_uses_the_declared_trace_width_and_full_read_floor() {
    // At first the floor is zero, so its stored length cannot reveal the trace width.
    let commands = r#"a load provider width=2 begin
feed 0 as fed : (int,int);
output rows = fed;
a end-load
b plan bad rows=provider::rows begin
input rows : (int,int);
output out = rows;
b end-plan
s seal provider 0 []
t trim provider::rows [2,3]
p plan preview width=2 rows=provider::rows begin
input rows : (int,int);
output out = rows | lift;
p end-plan
"#;
    let out = session(commands, "all");
    assert!(out.contains("b err cannot import trace \"provider::rows\" of width 2 into width 1"), "{out}");
    assert!(out.contains("p data Imported histories advance to G = [2, 3]"), "{out}");
    assert!(out.contains("p ok planned \"preview\" (4 stages)"), "{out}");
}

#[test]
fn explain_reindexes_restricted_trace_for_a_call() {
    let commands = r#"p load prod begin
feed 0 as fed : (int,int);
output rows = fed;
p end-load
l load why x=prod::rows explain begin
func pick<K,V> {
    input rows : (K,V);
    output counts = rows | map((k, _) -> k) | count;
    output least = rows | min;
}
let r = region { let rows = ::x; };
input x : (int,int);
let p = call pick { rows = r::rows };
output answer = p::least;
l end-load
w feed prod 0 1 val=9 time=0
v feed prod 0 1 val=3 time=0
s seal prod 0 []
q feed why query 1 val=3,42 time=0
e seal why query []
f peek why::demand_x as-of 0
"#;
    assert_minimum_demand(commands);
}

#[test]
fn explain_inserts_its_round_after_the_whole_root_time() {
    // The second root coordinate (5) exceeds the user round (2). Using
    // that coordinate as the round in the reverse walk loses the demand.
    let commands = r#"l load why width=2 explain begin
func pick<K,V> { input rows : (K,V); output least = rows | min; }
feed x : (int,int);
let rounds = loop {
    let p = call pick { rows = ::x | delay((_,_) -> (0,5,2)) };
    let found = p::least;
};
output answer = rounds::found;
l end-load
w feed why x 1 val=9 time=[2,1]
v feed why x 1 val=3 time=[2,1]
s seal why x []
q feed why query 1 val=3,42 time=[2,5]
e seal why query []
f peek why::demand_x as-of [2,5]
"#;
    assert_minimum_demand(commands);
}

fn assert_minimum_demand(commands: &str) {
    for passes in ["none", "all"] {
        let out = session(commands, passes);
        assert!(!out.contains(" err "), "{out}");
        let demand: Vec<_> = out.lines().filter(|line| line.starts_with("f data ")).collect();
        assert_eq!(demand, ["f data 1 val=3"], "{out}");
    }
}

#[test]
fn explain_scale_traces_nonzero_factors() {
    let commands = r#"l load why width=2 explain begin
feed x : ((int,int),int);
output answer = x | scale;
l end-load
a feed why x 1,6 val=9 time=[2,1]
b feed why x 1,6 val=-3 time=[2,1]
c feed why x 1,6 val=0 time=[2,1]
d feed why x 1,7 val=1 time=[2,1]
s seal why x []
q feed why query 1 val=6,42 time=[2,5]
e seal why query []
f peek why::demand_x as-of [2,5]
"#;
    for passes in ["none", "all"] {
        let out = session(commands, passes);
        assert!(!out.contains(" err "), "{out}");
        let demand: Vec<_> = out.lines().filter(|line| line.starts_with("f data ")).collect();
        assert_eq!(demand, ["f data tuple(1,6) val=-3", "f data tuple(1,6) val=9"], "{out}");
    }
}
