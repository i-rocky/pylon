mod check_env_example;
mod helm_test;
mod test_no_infra;
mod tune;

use std::env;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    let Some(cmd) = args.next() else {
        print_usage();
        return ExitCode::FAILURE;
    };
    let rest: Vec<String> = args.collect();

    let result = match cmd.as_str() {
        "test-no-infra" => test_no_infra::run(&repo_root(), &rest),
        "check-env-example" => check_env_example::run(&repo_root()),
        "helm-test" => helm_test::run(&repo_root()),
        "tune" => tune::run(&rest),
        "-h" | "--help" | "help" => {
            print_usage();
            return ExitCode::SUCCESS;
        }
        other => Err(format!("unknown xtask command: {other}")),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("FAIL: {err}");
            ExitCode::FAILURE
        }
    }
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask crate must live under repository root")
        .to_path_buf()
}

fn print_usage() {
    eprintln!(
        "Usage: cargo xtask <command> [args...]\n\
         \n\
         Commands:\n\
         \x20 test-no-infra      Run unit, binary, and no-infra integration tests\n\
         \x20 check-env-example  Verify pylon.env.example against configuration.md and config.rs\n\
         \x20 helm-test          Lint and render-test the Helm chart via Docker\n\
         \x20 tune [--dry-run]   Apply Linux kernel sysctl tuning for high connection counts"
    );
}
