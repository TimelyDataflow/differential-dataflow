//! Exercise the session parser, call checks, install and rendered timestamps together.
use std::io::Write;
use std::process::{Command, Stdio};

fn session(commands: &str) -> String {
    let mut server = Command::new(env!("CARGO_BIN_EXE_ddir_server"))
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
        ("r11", 1, "int", false),
        ("r12", 1, "int,int", false),
        ("r21", 2, "int", false),
        ("r22", 2, "int,int", false),
        ("n2", 2, "int,int", true),
        ("n3", 2, "int,int,int", true),
    ] {
        let call = "let f = call id { x = a | lift }; let result = f::result;";
        let body = if nested {
            format!("let r = region {{ let l = loop {{ {call} }}; }}; output out = r::l::result;")
        } else {
            format!("{call} output out = result;")
        };
        commands.push_str(&format!(
            "{id} load {id} width={width} begin\n\
             func id<K> {{ input x : (K, (int, ({signature}))); output result = x; }}\n\
             let a = input 0 : (int,int);\n{body}\n{id} end-load\n"
        ));
    }
    for id in ["r22", "n3"] {
        commands.push_str(&format!(
            "w feed {id} 0 9 val=8 time=[2,3]\ns seal {id} 0 []\nq{id} peek {id}::out as-of [2,3]\n"
        ));
    }
    let out = session(&commands);
    for id in ["r11", "r22", "n3"] {
        assert!(out.contains(&format!("{id} ok installed")), "{out}");
    }
    for id in ["r12", "r21", "n2"] {
        assert!(out.contains(&format!("{id} err call `")), "{out}");
    }
    assert!(out.contains("qr22 data 9 val=tuple(8,tuple(2,3))\n"), "{out}");
    assert!(out.contains("qn3 data 9 val=tuple(8,tuple(2,3,0))\n"), "{out}");
}
