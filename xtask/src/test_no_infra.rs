use std::env;
use std::path::Path;
use std::process::Command;

const NO_INFRA_TESTS: &[&str] = &[
    "admin",
    "health",
    "integration",
    "metrics",
    "percore",
    "percore_drain",
    "percore_liveness",
    "percore_multiworker",
    "percore_nonblocking_establish",
    "percore_overload",
    "percore_selective_drain",
    "percore_wiring",
    "percore_worker_panic",
    "readiness_states",
    "rest",
    "signin",
    "tls",
    "watchlist",
    "webhooks",
];

pub fn run(repo_root: &Path, extra_args: &[String]) -> Result<(), String> {
    let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let mut cmd = Command::new(cargo);
    cmd.current_dir(repo_root)
        .args(["test", "-p", "pylon", "--locked", "--lib", "--bin", "pylon"]);

    for test in NO_INFRA_TESTS {
        cmd.args(["--test", test]);
    }

    cmd.args(["--", "--test-threads=1"]);
    let forwarded = extra_args
        .strip_prefix(&["--".to_string()])
        .unwrap_or(extra_args);
    cmd.args(forwarded);

    let status = cmd
        .status()
        .map_err(|e| format!("failed to run cargo test: {e}"))?;
    if !status.success() {
        return Err(format!("cargo test exited with {status}"));
    }
    Ok(())
}
