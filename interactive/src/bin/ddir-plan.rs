//! Print preparation stages without installing a dataflow.

use std::collections::BTreeMap;
use std::io::{self, Write};
use interactive::server::{host_time, parse_point, parse_width};

fn run() -> Result<(), String> {
    let mut options = interactive::plan::PrintOptions::default();
    let mut files = Vec::new();
    let mut emit_ddp = false;
    let mut check_roundtrip = false;
    let mut stage = interactive::plan::ddp::DdpStage::AsOf;
    let mut as_of = host_time(0);
    let mut width = None;
    let mut passes = interactive::passes::Config::default();
    let mut bindings: Vec<(String, String)> = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--as-of" => as_of = parse_point(&args.next().ok_or("--as-of requires a point")?)?,
            "--width" => {
                let n = parse_width(&args.next().ok_or("--width requires a coordinate count")?)?;
                if width.replace(n).is_some() { return Err("duplicate --width for the same file".into()); }
            }
            "--lambda-source" => options.lambda_source = true,
            "--check-lambdas" => options.check_lambdas = true,
            "--emit-ddp" => emit_ddp = true,
            "--emit-ddp-stage" => {
                let name = args.next().ok_or("--emit-ddp-stage requires parsed, lowered, optimized, projected, or as-of")?;
                stage = interactive::plan::ddp::DdpStage::ALL.into_iter().find(|stage| stage.name() == name)
                    .ok_or_else(|| format!("unknown DDP stage {name:?}"))?;
                emit_ddp = true;
            }
            "--check-roundtrip" => check_roundtrip = true,
            // `--bind label=trace` binds an input of the next file, as a load does.
            "--bind" => {
                let binding = args.next().ok_or("--bind requires label=trace")?;
                let (label, trace) = binding.split_once('=').ok_or("--bind requires label=trace")?;
                bindings.push((label.to_string(), trace.to_string()));
            }
            "--passes" => passes = interactive::passes::Config::parse(&args.next().ok_or("--passes requires a list, such as all, none, or all,-projection")?)?,
            _ if arg.starts_with("--") => return Err(format!("unknown option {arg}")),
            // `name=file.ddp` plans the file as program `name`; otherwise the program is named by the file's stem.
            // Its outputs are traces later files' inputs may bind, as `<name>::<output>`.
            _ => {
                let (name, file) = match arg.split_once('=') {
                    Some((name, file)) => (name.to_string(), file.to_string()),
                    None => (std::path::Path::new(&arg).file_stem().map_or(arg.clone(), |s| s.to_string_lossy().into_owned()), arg),
                };
                files.push((interactive::names::canonical(&name), file, width.take().unwrap_or(1), std::mem::take(&mut bindings)));
            }
        }
    }
    if files.is_empty() { return Err("usage: ddir-plan [--as-of T] [--passes LIST] [--emit-ddp | --emit-ddp-stage STAGE | --lambda-source] [--check-lambdas] [--check-roundtrip] [--width N] [--bind label=trace ...] [name=]file.ddp [[--width N] [--bind label=trace ...] [name=]more.ddp ...]".into()); }
    if width.is_some() { return Err("--width applies to the file after it".into()); }
    if !bindings.is_empty() { return Err("--bind binds an input of the file after it".into()); }
    if emit_ddp && options.lambda_source { return Err("--emit-ddp always checks source against the compiled graph".into()); }
    if check_roundtrip && !emit_ddp { return Err("--check-roundtrip requires --emit-ddp".into()); }
    let mut catalog = BTreeMap::<String, (interactive::scope_ir::RowShape, usize)>::new();
    let mut incomplete = false;
    let mut out = io::stdout().lock();
    for (i, (program, file, width, bindings)) in files.iter().enumerate() {
        let text = std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
        let bindings: Vec<(&str, &str)> = bindings.iter().map(|(label, trace)| (label.as_str(), trace.as_str())).collect();
        let plan = |text: &str| interactive::plan::report_at_width(
            text, &bindings, &|name| catalog.get(name).map(|(shape, _)| shape.clone()), &passes, *width,
            |p| {
                p.check_root_width(program, |name| catalog.get(name).map(|(_, width)| *width))?;
                Ok(as_of.clone())
            },
        ).map_err(|e| format!("{file}: {e}"));
        let report = plan(&text)?;
        if emit_ddp {
            // Earlier files supply traces. Only the requested (last) program is emitted.
            if i + 1 == files.len() {
                let printed = report.emit_ddp_at(stage)?;
                write!(out, "{}", printed.text).map_err(|e| e.to_string())?;
                eprintln!("Lambdas: source={}, graph={}, graph_changed={}", printed.lambdas.source, printed.lambdas.graph, printed.lambdas.graph_changed);
                incomplete |= printed.lambdas.graph_changed != 0;
                if check_roundtrip {
                    let reparsed = plan(&printed.text)?;
                    let differences = report.compare_final(&reparsed);
                    let stable = reparsed.emit_ddp_at(stage)?.text == printed.text;
                    eprintln!("Round trip: plan={}, text={}", if differences.is_empty() { "same" } else { "different" }, if stable { "stable" } else { "changed" });
                    for difference in &differences { eprintln!("Mismatch: {difference}"); }
                    if !differences.is_empty() || !stable {
                        return Err("round-trip diagnostic found a difference after replanning".into());
                    }
                }
            }
        } else {
            let printed = report.print_with(options);
            if options.check_lambdas {
                incomplete |= printed.lambdas.failed != 0 || printed.lambdas.checked != printed.lambdas.printed;
            }
            writeln!(out, "Program {}\n{}", i + 1, printed.text).map_err(|e| e.to_string())?;
        }
        // Earlier views can print even when the final stage is missing bindings.
        let problems = &report.stages.last().unwrap().problems;
        if emit_ddp {
            for problem in problems { eprintln!("{file}: {problem}"); }
        }
        // Lowered diagnostics can mention an unread bound input that cleanup removed.
        incomplete |= !report.unresolved.is_empty() || !problems.is_empty();
        for (name, shape) in report.exports {
            let name = interactive::server::output_name(program, &name);
            if catalog.insert(name.clone(), (shape, *width)).is_some() { return Err(format!("duplicate output {name:?}")); }
        }
    }
    if incomplete { Err("planning incomplete; see bound inputs, shape problems, and lambda checks above".into()) }
    else { Ok(()) }
}

fn main() {
    if let Err(error) = run() {
        eprintln!("ddir-plan: {error}");
        std::process::exit(1);
    }
}
