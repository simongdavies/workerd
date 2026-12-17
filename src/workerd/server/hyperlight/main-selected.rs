// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

fn main() -> std::process::ExitCode {
    eprintln!("HL-STARTUP-DIAG: selected executor main entered");
    eprintln!("HL-STARTUP-DIAG: constructing Executor");
    let result = executor::Executor::new(std::collections::HashMap::default())
        .map(|engine| {
            eprintln!("HL-STARTUP-DIAG: Executor constructed");
            engine
        })
        .and_then(|engine| {
            engine.with_worker_admission_factory(executor::selected_worker_from_socket)
        })
        .and_then(|engine| {
            let args: Vec<_> = std::env::args().skip(1).collect();
            if args.is_empty() {
                eprintln!("HL-STARTUP-DIAG: entering demo-compatible call queue");
                return executor::run_with_demo_protocol(engine);
            }
            if args.first().map(String::as_str) == Some("--test-artifact") {
                let admission = executor::protocol::decode_test_args(&args)?;
                return engine.test_artifact(
                    admission.length,
                    admission.budget,
                    &admission.digest,
                    &admission.argv,
                );
            }
            let admission = executor::protocol::decode_serve_args(&args)?;
            engine.serve_artifact(
                admission.length,
                admission.budget,
                &admission.digest,
                &admission.socket,
            )
        });
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Selected Worker entry failed: {error:#}");
            std::process::ExitCode::FAILURE
        }
    }
}
